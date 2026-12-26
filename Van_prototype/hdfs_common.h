#ifndef HDFS_COMMON_H
#define HDFS_COMMON_H

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#include <windows.h>
static inline double now_sec(void) {
    static LARGE_INTEGER freq;
    static int init = 0;
    if (!init) {
        QueryPerformanceFrequency(&freq);
        init = 1;
    }
    LARGE_INTEGER t;
    QueryPerformanceCounter(&t);
    return (double)t.QuadPart / (double)freq.QuadPart;
}
#else
#include <time.h>
static inline double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}
#endif

/* Cross-platform 64-bit file seek/tell */
static inline int file_seek64(FILE *fp, int64_t offset, int origin) {
#ifdef _WIN32
    return _fseeki64(fp, offset, origin);
#else
    return fseeko(fp, (off_t)offset, origin);
#endif
}

static inline int64_t file_tell64(FILE *fp) {
#ifdef _WIN32
    return _ftelli64(fp);
#else
    return (int64_t)ftello(fp);
#endif
}

/* =========================================================================
 * 29 Canonical HDFS_v1 Event Templates (E1..E29) + E_UNKNOWN (0)
 * ========================================================================= */
#define NUM_EVENTS 29

typedef enum {
    E_UNKNOWN = 0,
    E1, E2, E3, E4, E5, E6, E7, E8, E9, E10,
    E11, E12, E13, E14, E15, E16, E17, E18, E19, E20,
    E21, E22, E23, E24, E25, E26, E27, E28, E29,
    EVENT_COUNT /* 30 */
} EventId;

static const char *EVENT_NAMES[EVENT_COUNT] = {
    "UNKNOWN",
    "E1",  "E2",  "E3",  "E4",  "E5",  "E6",  "E7",  "E8",  "E9",  "E10",
    "E11", "E12", "E13", "E14", "E15", "E16", "E17", "E18", "E19", "E20",
    "E21", "E22", "E23", "E24", "E25", "E26", "E27", "E28", "E29"
};

static inline int contains_n(const char *hay, size_t hay_len, const char *needle) {
    size_t nlen = strlen(needle);
    if (nlen == 0 || hay_len < nlen) return 0;
    const char *end = hay + hay_len - nlen + 1;
    for (const char *p = hay; p < end; ++p) {
        if (p[0] == needle[0] && memcmp(p, needle, nlen) == 0) {
            return 1;
        }
    }
    return 0;
}

/*
 * Parse timestamp "YYMMDD HHMMSS" at the beginning of a log line.
 * Returns 1 on success and writes packed integer YYMMDDHHMMSS into *out_ts.
 */
static inline int parse_timestamp(const char *line, size_t len, int64_t *out_ts) {
    if (len < 13 || line[6] != ' ') return 0;
    int64_t val = 0;
    for (int i = 0; i < 6; ++i) {
        unsigned char ch = (unsigned char)line[i];
        if (ch < '0' || ch > '9') return 0;
        val = val * 10 + (ch - '0');
    }
    for (int i = 7; i < 13; ++i) {
        unsigned char ch = (unsigned char)line[i];
        if (ch < '0' || ch > '9') return 0;
        val = val * 10 + (ch - '0');
    }
    *out_ts = val;
    return 1;
}

/* Convert packed YYMMDDHHMMSS to approximate monotonic seconds since 2000-01-01. */
static inline int64_t packed_ts_to_sec(int64_t ts) {
    int sec = (int)(ts % 100); ts /= 100;
    int min = (int)(ts % 100); ts /= 100;
    int hr  = (int)(ts % 100); ts /= 100;
    int day = (int)(ts % 100); ts /= 100;
    int mon = (int)(ts % 100); ts /= 100;
    int yr  = (int)ts + 2000;

    static const int mdays[12] = {0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334};
    int64_t y = yr - 2000;
    int64_t days = y * 365 + (y + 3) / 4;
    if (mon >= 1 && mon <= 12) days += mdays[mon - 1];
    if (mon > 2 && (yr % 4 == 0 && (yr % 100 != 0 || yr % 400 == 0))) days += 1;
    days += (day - 1);
    return days * 86400LL + hr * 3600LL + min * 60LL + sec;
}

/* Format packed YYMMDDHHMMSS into "YYMMDD HHMMSS" */
static inline void format_packed_ts(int64_t ts, char out[16]) {
    int sec = (int)(ts % 100); ts /= 100;
    int min = (int)(ts % 100); ts /= 100;
    int hr  = (int)(ts % 100); ts /= 100;
    int day = (int)(ts % 100); ts /= 100;
    int mon = (int)(ts % 100); ts /= 100;
    int yr  = (int)(ts % 100);
    snprintf(out, 16, "%02d%02d%02d %02d%02d%02d", yr, mon, day, hr, min, sec);
}

/* Skip "<Date> <Time> <Pid> <Level> <Component>:" to locate <Content>. */
static inline const char *extract_content(const char *line, size_t len, size_t *content_len) {
    int spaces = 0;
    size_t i = 0;
    while (i < len && spaces < 4) {
        if (line[i] == ' ') spaces++;
        i++;
    }
    if (spaces == 4) {
        while (i < len && line[i] != ':') i++;
        if (i < len && line[i] == ':') {
            i++;
            if (i < len && line[i] == ' ') i++;
            *content_len = len - i;
            return line + i;
        }
    }
    *content_len = len;
    return line;
}

/* Match a log line content against the 29 HDFS_v1 event templates. */
static inline EventId classify_hdfs_line(const char *line, size_t len) {
    size_t clen = 0;
    const char *c = extract_content(line, len, &clen);
    if (clen == 0) return E_UNKNOWN;

    /* NameNode events (E22..E29) */
    if (contains_n(c, clen, "BLOCK*")) {
        if (contains_n(c, clen, "allocateBlock:")) return E22;
        if (contains_n(c, clen, "is added to invalidSet of")) return E23;
        if (contains_n(c, clen, "from neededReplications")) return E24;
        if (contains_n(c, clen, "to replicate")) return E25;
        if (contains_n(c, clen, "blockMap updated:")) return E26;
        if (contains_n(c, clen, "Redundant addStoredBlock")) return E27;
        if (contains_n(c, clen, "But it does not belong to any file")) return E28;
    }
    if (contains_n(c, clen, "PendingReplicationMonitor timed out block")) return E29;

    /* PacketResponder events (E8, E10, E11) */
    if (contains_n(c, clen, "PacketResponder")) {
        if (contains_n(c, clen, "terminating")) return E11;
        if (contains_n(c, clen, "Interrupted")) return E8;
        if (contains_n(c, clen, "Exception")) return E10;
    }

    /* Received / Receiving block (E5, E6, E9, E13) */
    if (contains_n(c, clen, "Receiving block")) return E5;
    if (contains_n(c, clen, "Received block")) {
        if (contains_n(c, clen, "src:")) return E6;
        return E9;
    }
    if (contains_n(c, clen, "Receiving empty packet for block")) return E13;

    /* DataNode / FSDataset / DataBlockScanner events */
    if (contains_n(c, clen, "Adding an already existing block")) return E1;
    if (contains_n(c, clen, "Verification succeeded for")) return E2;
    if (contains_n(c, clen, "Served block")) return E3;
    if (contains_n(c, clen, "Got exception while serving")) return E4;
    if (contains_n(c, clen, "writeBlock") && contains_n(c, clen, "received exception")) return E7;
    if (contains_n(c, clen, "Exception writing block")) return E12;
    if (contains_n(c, clen, "Exception in receiveBlock for block")) return E14;
    if (contains_n(c, clen, "Changing block file offset of block")) return E15;
    if (contains_n(c, clen, "Transmitted block")) return E16;
    if (contains_n(c, clen, "Failed to transfer")) return E17;
    if (contains_n(c, clen, "Starting thread to transfer block")) return E18;
    if (contains_n(c, clen, "Reopen Block")) return E19;
    if (contains_n(c, clen, "Unexpected error trying to delete block")) return E20;
    if (contains_n(c, clen, "Deleting block")) return E21;

    return E_UNKNOWN;
}

/*
 * Find all occurrences of "blk_<signed_int64>" in a line.
 * - out_ids stores distinct blk_ids up to max_ids.
 * - *raw_occurrences stores total "blk_<num>" tokens found in the line.
 * Returns number of DISTINCT blk_ids stored in out_ids.
 */
static inline int find_block_ids(const char *line, size_t len,
                                 int64_t *out_ids, int max_ids,
                                 int *raw_occurrences) {
    int distinct = 0;
    int raw = 0;
    const char *p = line;
    const char *end = line + len;

    while (p + 4 < end) {
        if (p[0] == 'b' && p[1] == 'l' && p[2] == 'k' && p[3] == '_') {
            const char *q = p + 4;
            int neg = 0;
            if (q < end && *q == '-') {
                neg = 1;
                q++;
            }
            if (q < end && *q >= '0' && *q <= '9') {
                uint64_t uval = 0;
                while (q < end && *q >= '0' && *q <= '9') {
                    uval = uval * 10 + (uint64_t)(*q - '0');
                    q++;
                }
                int64_t id = neg ? -(int64_t)uval : (int64_t)uval;
                raw++;

                int seen = 0;
                for (int i = 0; i < distinct; ++i) {
                    if (out_ids[i] == id) {
                        seen = 1;
                        break;
                    }
                }
                if (!seen && distinct < max_ids) {
                    out_ids[distinct++] = id;
                }
                p = q;
                continue;
            }
        }
        p++;
    }

    if (raw_occurrences) *raw_occurrences = raw;
    return distinct;
}

/* =========================================================================
 * Open-Addressing Hash Table: blk_id -> uint32_t counts[29]
 * ========================================================================= */
typedef struct {
    int64_t  blk_id;
    uint32_t counts[NUM_EVENTS]; /* index 0 -> E1, ..., index 28 -> E29 */
    uint8_t  used;
} BlockEntry;

typedef struct {
    BlockEntry *entries;
    size_t capacity; /* always a power of 2 */
    size_t size;     /* number of used entries */
} BlockMap;

static inline uint64_t hash_i64(int64_t x) {
    uint64_t z = (uint64_t)x;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

static inline int block_map_init(BlockMap *m, size_t initial_cap) {
    size_t cap = 64;
    while (cap < initial_cap) cap <<= 1;
    m->entries = (BlockEntry *)calloc(cap, sizeof(BlockEntry));
    if (!m->entries) return -1;
    m->capacity = cap;
    m->size = 0;
    return 0;
}

static inline void block_map_free(BlockMap *m) {
    free(m->entries);
    m->entries = NULL;
    m->capacity = 0;
    m->size = 0;
}

static inline int block_map_grow(BlockMap *m) {
    size_t new_cap = m->capacity * 2;
    BlockEntry *new_entries = (BlockEntry *)calloc(new_cap, sizeof(BlockEntry));
    if (!new_entries) return -1;

    size_t mask = new_cap - 1;
    for (size_t i = 0; i < m->capacity; ++i) {
        if (!m->entries[i].used) continue;
        size_t idx = (size_t)hash_i64(m->entries[i].blk_id) & mask;
        while (new_entries[idx].used) {
            idx = (idx + 1) & mask;
        }
        new_entries[idx] = m->entries[i];
    }

    free(m->entries);
    m->entries = new_entries;
    m->capacity = new_cap;
    return 0;
}

static inline int block_map_add(BlockMap *m, int64_t blk_id, EventId ev) {
    if (ev < E1 || ev > E29) return 0;
    if ((m->size + 1) * 10 >= m->capacity * 7) {
        if (block_map_grow(m) != 0) return -1;
    }
    size_t mask = m->capacity - 1;
    size_t idx = (size_t)hash_i64(blk_id) & mask;
    while (m->entries[idx].used) {
        if (m->entries[idx].blk_id == blk_id) {
            m->entries[idx].counts[ev - 1]++;
            return 0;
        }
        idx = (idx + 1) & mask;
    }
    m->entries[idx].used = 1;
    m->entries[idx].blk_id = blk_id;
    m->entries[idx].counts[ev - 1] = 1;
    m->size++;
    return 0;
}

static inline int block_map_add_entry(BlockMap *dst, const BlockEntry *src) {
    if ((dst->size + 1) * 10 >= dst->capacity * 7) {
        if (block_map_grow(dst) != 0) return -1;
    }
    size_t mask = dst->capacity - 1;
    size_t idx = (size_t)hash_i64(src->blk_id) & mask;
    while (dst->entries[idx].used) {
        if (dst->entries[idx].blk_id == src->blk_id) {
            for (int e = 0; e < NUM_EVENTS; ++e) {
                dst->entries[idx].counts[e] += src->counts[e];
            }
            return 0;
        }
        idx = (idx + 1) & mask;
    }
    dst->entries[idx] = *src;
    dst->size++;
    return 0;
}

static inline int block_map_merge(BlockMap *dst, const BlockMap *src) {
    for (size_t i = 0; i < src->capacity; ++i) {
        if (!src->entries[i].used) continue;
        if (block_map_add_entry(dst, &src->entries[i]) != 0) return -1;
    }
    return 0;
}

/* =========================================================================
 * Ranking structures for Top-K Event types and Top-K Block IDs
 * ========================================================================= */
typedef struct {
    int      event_id; /* 1..29 */
    uint64_t count;
} EventStat;

typedef struct {
    int64_t  blk_id;
    uint64_t total;
} BlockStat;

static inline int cmp_event_stat_desc(const void *a, const void *b) {
    const EventStat *sa = (const EventStat *)a;
    const EventStat *sb = (const EventStat *)b;
    if (sb->count > sa->count) return 1;
    if (sb->count < sa->count) return -1;
    return sa->event_id - sb->event_id;
}

static inline int cmp_block_stat_desc(const void *a, const void *b) {
    const BlockStat *sa = (const BlockStat *)a;
    const BlockStat *sb = (const BlockStat *)b;
    if (sb->total > sa->total) return 1;
    if (sb->total < sa->total) return -1;
    if (sa->blk_id < sb->blk_id) return -1;
    if (sa->blk_id > sb->blk_id) return 1;
    return 0;
}

/* Write BlockMap to CSV: BlockId,Total,E1,...,E29 */
static inline int write_block_map_csv(const char *path, const BlockMap *m) {
    FILE *fp = fopen(path, "wb");
    if (!fp) {
        perror("fopen csv output");
        return -1;
    }
    fprintf(fp, "BlockId,Total");
    for (int e = 1; e <= NUM_EVENTS; ++e) {
        fprintf(fp, ",E%d", e);
    }
    fputc('\n', fp);

    for (size_t i = 0; i < m->capacity; ++i) {
        const BlockEntry *be = &m->entries[i];
        if (!be->used) continue;
        uint64_t row_sum = 0;
        for (int e = 0; e < NUM_EVENTS; ++e) row_sum += be->counts[e];
        fprintf(fp, "blk_%lld,%llu", (long long)be->blk_id, (unsigned long long)row_sum);
        for (int e = 0; e < NUM_EVENTS; ++e) {
            fprintf(fp, ",%u", be->counts[e]);
        }
        fputc('\n', fp);
    }

    fclose(fp);
    return 0;
}

/* Print Top-K events and Top-K blocks */
static inline void print_rollup_topk(const BlockMap *m, int top_k, double *out_rollup_sec) {
    double t0 = now_sec();

    uint64_t col_totals[NUM_EVENTS] = {0};
    BlockStat *bstats = NULL;
    if (m->size > 0) {
        bstats = (BlockStat *)malloc(m->size * sizeof(BlockStat));
    }

    size_t bi = 0;
    for (size_t i = 0; i < m->capacity; ++i) {
        const BlockEntry *be = &m->entries[i];
        if (!be->used) continue;
        uint64_t row_sum = 0;
        for (int e = 0; e < NUM_EVENTS; ++e) {
            uint32_t c = be->counts[e];
            row_sum += c;
            col_totals[e] += c;
        }
        if (bstats) {
            bstats[bi].blk_id = be->blk_id;
            bstats[bi].total = row_sum;
            bi++;
        }
    }

    EventStat estats[NUM_EVENTS];
    for (int e = 0; e < NUM_EVENTS; ++e) {
        estats[e].event_id = e + 1;
        estats[e].count = col_totals[e];
    }
    qsort(estats, NUM_EVENTS, sizeof(EventStat), cmp_event_stat_desc);

    if (bstats && bi > 1) {
        qsort(bstats, bi, sizeof(BlockStat), cmp_block_stat_desc);
    }

    double t1 = now_sec();
    if (out_rollup_sec) *out_rollup_sec = t1 - t0;

    int ke = top_k < NUM_EVENTS ? top_k : NUM_EVENTS;
    printf("\n--- Top-%d Event Types (column roll-up) ---\n", ke);
    for (int i = 0; i < ke; ++i) {
        if (estats[i].count == 0) break;
        printf("#%-2d %-4s : %llu\n", i + 1, EVENT_NAMES[estats[i].event_id],
               (unsigned long long)estats[i].count);
    }

    int kb = (size_t)top_k < bi ? top_k : (int)bi;
    printf("\n--- Top-%d Block IDs (row roll-up) ---\n", kb);
    for (int i = 0; i < kb; ++i) {
        printf("#%-2d blk_%lld : %llu events\n", i + 1,
               (long long)bstats[i].blk_id, (unsigned long long)bstats[i].total);
    }

    free(bstats);
}

#endif /* HDFS_COMMON_H */
