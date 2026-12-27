#ifndef HDFS_COMMON_H
#define HDFS_COMMON_H

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <direct.h>
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#endif

#define LINE_TAIL_GUARD 65536
#define DEFAULT_CHUNK_MB 4
#define NUM_EVENTS 29
#define NUM_LEVELS 4
#define NUM_COMPS 10

typedef enum {
    E_UNKNOWN = 0,
    E1, E2, E3, E4, E5, E6, E7, E8, E9, E10,
    E11, E12, E13, E14, E15, E16, E17, E18, E19, E20,
    E21, E22, E23, E24, E25, E26, E27, E28, E29,
    EVENT_COUNT
} EventId;

static const char *EVENT_NAMES[EVENT_COUNT] = {
    "UNKNOWN",
    "E1",  "E2",  "E3",  "E4",  "E5",  "E6",  "E7",  "E8",  "E9",  "E10",
    "E11", "E12", "E13", "E14", "E15", "E16", "E17", "E18", "E19", "E20",
    "E21", "E22", "E23", "E24", "E25", "E26", "E27", "E28", "E29"
};

static const char *LEVEL_NAMES[NUM_LEVELS] = {
    "INFO", "WARN", "ERROR", "OTHER"
};

static const char *COMP_NAMES[NUM_COMPS] = {
    "dfs.FSNamesystem",
    "dfs.DataNode$PacketResponder",
    "dfs.DataNode$DataXceiver",
    "dfs.FSDataset",
    "dfs.DataBlockScanner",
    "dfs.DataNode",
    "dfs.DataNode$DataTransfer",
    "dfs.DataNode$BlockReceiver",
    "dfs.PendingReplicationBlocks$PendingReplicationMonitor",
    "OTHER"
};

static inline double now_sec(void) {
#ifdef _WIN32
    static LARGE_INTEGER freq;
    static int init = 0;
    if (!init) {
        QueryPerformanceFrequency(&freq);
        init = 1;
    }
    LARGE_INTEGER t;
    QueryPerformanceCounter(&t);
    return (double)t.QuadPart / (double)freq.QuadPart;
#else
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
#endif
}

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

static inline int64_t get_file_size(const char *path) {
    FILE *fp = fopen(path, "rb");
    if (!fp) return -1;
    file_seek64(fp, 0, SEEK_END);
    int64_t sz = file_tell64(fp);
    fclose(fp);
    return sz;
}

static inline int make_dir_p(const char *path) {
    char tmp[1024];
    size_t len = strlen(path);
    if (len == 0 || len >= sizeof(tmp)) return -1;
    memcpy(tmp, path, len + 1);
    while (len > 1 && (tmp[len - 1] == '/' || tmp[len - 1] == '\\')) {
        tmp[--len] = '\0';
    }
    for (char *p = tmp + 1; *p; ++p) {
        if (*p == '/' || *p == '\\') {
            char ch = *p;
            *p = '\0';
#ifdef _WIN32
            if (!(strlen(tmp) == 2 && tmp[1] == ':')) _mkdir(tmp);
#else
            mkdir(tmp, 0755);
#endif
            *p = ch;
        }
    }
#ifdef _WIN32
    if (_mkdir(tmp) != 0 && errno != EEXIST) return -1;
#else
    if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
#endif
    return 0;
}

typedef struct {
    const char *data;
    int64_t size;
#ifdef _WIN32
    HANDLE hFile;
    HANDLE hMap;
#else
    int fd;
#endif
} MappedFile;

static inline int mmap_open(const char *path, MappedFile *mf) {
    memset(mf, 0, sizeof(*mf));
#ifdef _WIN32
    mf->hFile = CreateFileA(path, GENERIC_READ, FILE_SHARE_READ, NULL,
                            OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, NULL);
    if (mf->hFile == INVALID_HANDLE_VALUE) return -1;
    LARGE_INTEGER li;
    if (!GetFileSizeEx(mf->hFile, &li)) {
        CloseHandle(mf->hFile);
        mf->hFile = INVALID_HANDLE_VALUE;
        return -1;
    }
    mf->size = (int64_t)li.QuadPart;
    if (mf->size == 0) return 0;
    mf->hMap = CreateFileMappingA(mf->hFile, NULL, PAGE_READONLY, 0, 0, NULL);
    if (!mf->hMap) {
        CloseHandle(mf->hFile);
        mf->hFile = INVALID_HANDLE_VALUE;
        return -1;
    }
    mf->data = (const char *)MapViewOfFile(mf->hMap, FILE_MAP_READ, 0, 0, 0);
    if (!mf->data) {
        CloseHandle(mf->hMap);
        CloseHandle(mf->hFile);
        mf->hMap = NULL;
        mf->hFile = INVALID_HANDLE_VALUE;
        return -1;
    }
    return 0;
#else
    mf->fd = open(path, O_RDONLY);
    if (mf->fd < 0) return -1;
    struct stat st;
    if (fstat(mf->fd, &st) != 0) {
        close(mf->fd);
        mf->fd = -1;
        return -1;
    }
    mf->size = (int64_t)st.st_size;
    if (mf->size == 0) return 0;
    void *ptr = mmap(NULL, (size_t)mf->size, PROT_READ, MAP_PRIVATE, mf->fd, 0);
    if (ptr == MAP_FAILED) {
        close(mf->fd);
        mf->fd = -1;
        return -1;
    }
    mf->data = (const char *)ptr;
    return 0;
#endif
}

static inline void mmap_close(MappedFile *mf) {
#ifdef _WIN32
    if (mf->data) UnmapViewOfFile(mf->data);
    if (mf->hMap) CloseHandle(mf->hMap);
    if (mf->hFile && mf->hFile != INVALID_HANDLE_VALUE) CloseHandle(mf->hFile);
#else
    if (mf->data && mf->size > 0) munmap((void *)mf->data, (size_t)mf->size);
    if (mf->fd >= 0) close(mf->fd);
#endif
    memset(mf, 0, sizeof(*mf));
}

static inline int contains_n(const char *hay, size_t hay_len, const char *needle) {
    size_t nlen = strlen(needle);
    if (nlen == 0 || hay_len < nlen) return 0;
    const char *end = hay + hay_len - nlen + 1;
    for (const char *p = hay; p < end; ++p) {
        if (p[0] == needle[0] && memcmp(p, needle, nlen) == 0) return 1;
    }
    return 0;
}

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

static inline int parse_cli_ts(const char *s, int64_t *out_ts) {
    if (!s || s[0] == '\0' || strcmp(s, "0") == 0) return 0;
    int64_t val = 0;
    int digits = 0;
    for (const char *p = s; *p; ++p) {
        if (*p == ' ') continue;
        if (*p < '0' || *p > '9') return 0;
        val = val * 10 + (*p - '0');
        digits++;
    }
    if (digits != 12) return 0;
    *out_ts = val;
    return 1;
}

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

static inline void format_packed_ts(int64_t ts, char out[32]) {
    int sec = (int)(ts % 100); ts /= 100;
    int min = (int)(ts % 100); ts /= 100;
    int hr  = (int)(ts % 100); ts /= 100;
    int day = (int)(ts % 100); ts /= 100;
    int mon = (int)(ts % 100); ts /= 100;
    int yr  = (int)(ts % 100);
    snprintf(out, 32, "%02d%02d%02d %02d%02d%02d", yr, mon, day, hr, min, sec);
}

static inline void format_sec_to_ts(int64_t total_sec, char out[32]) {
    int64_t days = total_sec / 86400LL;
    int64_t rem = total_sec % 86400LL;
    if (rem < 0) {
        rem += 86400LL;
        days -= 1;
    }
    int hr = (int)(rem / 3600LL);
    int min = (int)((rem % 3600LL) / 60LL);
    int sec = (int)(rem % 60LL);

    static const int mdays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    int yr = 2000;
    while (1) {
        int leap = (yr % 4 == 0 && (yr % 100 != 0 || yr % 400 == 0));
        int yd = 365 + leap;
        if (days < yd) break;
        days -= yd;
        yr++;
    }
    int leap = (yr % 4 == 0 && (yr % 100 != 0 || yr % 400 == 0));
    int mon = 0;
    while (mon < 12) {
        int md = mdays[mon] + (mon == 1 ? leap : 0);
        if (days < md) break;
        days -= md;
        mon++;
    }
    int day = (int)days + 1;
    snprintf(out, 32, "%02d%02d%02d %02d%02d%02d", yr % 100, mon + 1, day, hr, min, sec);
}

static inline int classify_level(const char *s, size_t n) {
    if (n == 4 && memcmp(s, "INFO", 4) == 0) return 0;
    if (n == 4 && memcmp(s, "WARN", 4) == 0) return 1;
    if (n == 5 && memcmp(s, "ERROR", 5) == 0) return 2;
    return 3;
}

static inline int classify_comp(const char *s, size_t n) {
    for (int i = 0; i < NUM_COMPS - 1; ++i) {
        size_t clen = strlen(COMP_NAMES[i]);
        if (n == clen && memcmp(s, COMP_NAMES[i], clen) == 0) return i;
    }
    return NUM_COMPS - 1;
}

static inline void parse_line_header(const char *line, size_t len,
                                     int *level_id, int *comp_id,
                                     const char **content, size_t *content_len) {
    size_t i = 0;
    int spaces = 0;
    size_t lvl_start = 0, lvl_end = 0;
    while (i < len && spaces < 4) {
        if (line[i] == ' ') {
            spaces++;
            if (spaces == 3) lvl_start = i + 1;
            else if (spaces == 4) lvl_end = i;
        }
        i++;
    }
    if (spaces == 4) {
        *level_id = classify_level(line + lvl_start, lvl_end - lvl_start);
        size_t comp_start = i;
        while (i < len && line[i] != ':') i++;
        if (i < len && line[i] == ':') {
            *comp_id = classify_comp(line + comp_start, i - comp_start);
            i++;
            if (i < len && line[i] == ' ') i++;
            *content = line + i;
            *content_len = len - i;
            return;
        }
    }
    *level_id = 3;
    *comp_id = NUM_COMPS - 1;
    *content = line;
    *content_len = len;
}

static inline EventId classify_hdfs_content(const char *c, size_t clen) {
    if (clen == 0) return E_UNKNOWN;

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

    if (contains_n(c, clen, "PacketResponder")) {
        if (contains_n(c, clen, "terminating")) return E11;
        if (contains_n(c, clen, "Exception")) return E10;
        if (contains_n(c, clen, "Interrupted")) return E8;
    }

    if (contains_n(c, clen, "Receiving block")) return E5;
    if (contains_n(c, clen, "Received block")) {
        if (contains_n(c, clen, "src:")) return E6;
        return E9;
    }
    if (contains_n(c, clen, "Receiving empty packet for block")) return E13;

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

static inline EventId classify_hdfs_line(const char *line, size_t len) {
    int lvl = 0, cmp = 0;
    const char *c = NULL;
    size_t clen = 0;
    parse_line_header(line, len, &lvl, &cmp, &c, &clen);
    return classify_hdfs_content(c, clen);
}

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
                if (!seen && distinct < max_ids) out_ids[distinct++] = id;
                p = q;
                continue;
            }
        }
        p++;
    }
    if (raw_occurrences) *raw_occurrences = raw;
    return distinct;
}

static inline int64_t seek_line_start(FILE *fp, int64_t file_size, int64_t pos) {
    if (pos <= 0) return 0;
    if (pos >= file_size) return file_size;
    int64_t off = pos - 1;
    char buf[4096];
    while (off < file_size) {
        if (file_seek64(fp, off, SEEK_SET) != 0) return file_size;
        size_t n = fread(buf, 1, sizeof(buf), fp);
        if (n == 0) return file_size;
        const char *nl = (const char *)memchr(buf, '\n', n);
        if (nl) return off + (int64_t)(nl - buf) + 1;
        off += (int64_t)n;
    }
    return file_size;
}

static inline int peek_first_ts_at(FILE *fp, int64_t file_size, int64_t offset, int64_t *out_ts) {
    if (offset >= file_size) return 0;
    if (file_seek64(fp, offset, SEEK_SET) != 0) return 0;
    char buf[64];
    size_t n = fread(buf, 1, sizeof(buf), fp);
    return parse_timestamp(buf, n, out_ts);
}

static inline int64_t bsearch_ts_offset(FILE *fp, int64_t file_size, int64_t target, int upper) {
    int64_t lo = 0;
    int64_t hi = file_size;
    while (lo < hi) {
        int64_t mid = lo + (hi - lo) / 2;
        int64_t lstart = seek_line_start(fp, file_size, mid);
        int64_t ts = 0;
        if (lstart >= file_size || !peek_first_ts_at(fp, file_size, lstart, &ts)) {
            hi = mid;
            continue;
        }
        int go_right = upper ? (ts <= target) : (ts < target);
        if (go_right) {
            if (lstart + 1 > lo) lo = lstart + 1;
            else lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return seek_line_start(fp, file_size, lo);
}

static inline void find_time_byte_range(const char *path, int64_t file_size,
                                        int64_t ts_from, int has_from,
                                        int64_t ts_to, int has_to,
                                        int64_t *byte_from, int64_t *byte_to) {
    *byte_from = 0;
    *byte_to = file_size;
    if ((!has_from && !has_to) || file_size <= 0) return;

    FILE *fp = fopen(path, "rb");
    if (!fp) return;
    if (has_from) *byte_from = bsearch_ts_offset(fp, file_size, ts_from, 0);
    if (has_to) *byte_to = bsearch_ts_offset(fp, file_size, ts_to, 1);
    if (*byte_from > *byte_to) *byte_to = *byte_from;
    fclose(fp);
}

static inline int64_t read_base_sec(const char *path, int64_t file_size, int64_t offset) {
    if (offset >= file_size) return 0;
    FILE *fp = fopen(path, "rb");
    if (!fp) return 0;
    int64_t ts = 0;
    int ok = peek_first_ts_at(fp, file_size, offset, &ts);
    fclose(fp);
    return ok ? packed_ts_to_sec(ts) : 0;
}

typedef struct {
    int64_t  blk_id;
    uint32_t counts[NUM_EVENTS];
    uint8_t  used;
} BlockEntry;

typedef struct {
    BlockEntry *entries;
    size_t capacity;
    size_t size;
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

static inline void block_map_clear(BlockMap *m) {
    memset(m->entries, 0, m->capacity * sizeof(BlockEntry));
    m->size = 0;
}

static inline int block_map_grow(BlockMap *m) {
    size_t new_cap = m->capacity * 2;
    BlockEntry *ne = (BlockEntry *)calloc(new_cap, sizeof(BlockEntry));
    if (!ne) return -1;
    size_t mask = new_cap - 1;
    for (size_t i = 0; i < m->capacity; ++i) {
        if (!m->entries[i].used) continue;
        size_t idx = (size_t)hash_i64(m->entries[i].blk_id) & mask;
        while (ne[idx].used) idx = (idx + 1) & mask;
        ne[idx] = m->entries[i];
    }
    free(m->entries);
    m->entries = ne;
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

typedef struct {
    int64_t  bucket_idx;
    uint64_t total;
    uint32_t counts[NUM_EVENTS];
    uint8_t  used;
} WinEntry;

typedef struct {
    WinEntry *entries;
    size_t capacity;
    size_t size;
} WinMap;

static inline int win_map_init(WinMap *m, size_t cap) {
    size_t c = 64;
    while (c < cap) c <<= 1;
    m->entries = (WinEntry *)calloc(c, sizeof(WinEntry));
    if (!m->entries) return -1;
    m->capacity = c;
    m->size = 0;
    return 0;
}

static inline void win_map_free(WinMap *m) {
    free(m->entries);
    m->entries = NULL;
    m->capacity = 0;
    m->size = 0;
}

static inline int win_map_grow(WinMap *m) {
    size_t nc = m->capacity * 2;
    WinEntry *ne = (WinEntry *)calloc(nc, sizeof(WinEntry));
    if (!ne) return -1;
    size_t mask = nc - 1;
    for (size_t i = 0; i < m->capacity; ++i) {
        if (!m->entries[i].used) continue;
        size_t idx = (size_t)hash_i64(m->entries[i].bucket_idx) & mask;
        while (ne[idx].used) idx = (idx + 1) & mask;
        ne[idx] = m->entries[i];
    }
    free(m->entries);
    m->entries = ne;
    m->capacity = nc;
    return 0;
}

static inline int win_map_add(WinMap *m, int64_t bidx, EventId ev) {
    if ((m->size + 1) * 10 >= m->capacity * 7) {
        if (win_map_grow(m) != 0) return -1;
    }
    size_t mask = m->capacity - 1;
    size_t idx = (size_t)hash_i64(bidx) & mask;
    while (m->entries[idx].used) {
        if (m->entries[idx].bucket_idx == bidx) {
            m->entries[idx].total++;
            if (ev >= E1 && ev <= E29) m->entries[idx].counts[ev - 1]++;
            return 0;
        }
        idx = (idx + 1) & mask;
    }
    m->entries[idx].used = 1;
    m->entries[idx].bucket_idx = bidx;
    m->entries[idx].total = 1;
    if (ev >= E1 && ev <= E29) m->entries[idx].counts[ev - 1] = 1;
    m->size++;
    return 0;
}

static inline int win_map_merge(WinMap *dst, const WinMap *src) {
    for (size_t i = 0; i < src->capacity; ++i) {
        if (!src->entries[i].used) continue;
        const WinEntry *s = &src->entries[i];
        if ((dst->size + 1) * 10 >= dst->capacity * 7) {
            if (win_map_grow(dst) != 0) return -1;
        }
        size_t mask = dst->capacity - 1;
        size_t idx = (size_t)hash_i64(s->bucket_idx) & mask;
        while (dst->entries[idx].used) {
            if (dst->entries[idx].bucket_idx == s->bucket_idx) {
                dst->entries[idx].total += s->total;
                for (int e = 0; e < NUM_EVENTS; ++e) {
                    dst->entries[idx].counts[e] += s->counts[e];
                }
                goto next_win;
            }
            idx = (idx + 1) & mask;
        }
        dst->entries[idx] = *s;
        dst->size++;
    next_win:;
    }
    return 0;
}

typedef struct {
    int      event_id;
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

static inline int cmp_win_entry_asc(const void *a, const void *b) {
    const WinEntry *wa = (const WinEntry *)a;
    const WinEntry *wb = (const WinEntry *)b;
    if (wa->bucket_idx < wb->bucket_idx) return -1;
    if (wa->bucket_idx > wb->bucket_idx) return 1;
    return 0;
}

static inline int write_matrix_from_maps(const char *path, const BlockMap *maps, int nmaps) {
    FILE *fp = fopen(path, "wb");
    if (!fp) return -1;
    fprintf(fp, "BlockId,Total");
    for (int e = 1; e <= NUM_EVENTS; ++e) fprintf(fp, ",E%d", e);
    fputc('\n', fp);
    for (int k = 0; k < nmaps; ++k) {
        const BlockMap *m = &maps[k];
        for (size_t i = 0; i < m->capacity; ++i) {
            const BlockEntry *be = &m->entries[i];
            if (!be->used) continue;
            uint64_t row_sum = 0;
            for (int e = 0; e < NUM_EVENTS; ++e) row_sum += be->counts[e];
            fprintf(fp, "blk_%lld,%llu", (long long)be->blk_id, (unsigned long long)row_sum);
            for (int e = 0; e < NUM_EVENTS; ++e) fprintf(fp, ",%u", be->counts[e]);
            fputc('\n', fp);
        }
    }
    fclose(fp);
    return 0;
}

typedef struct {
    uint64_t event_cnt[EVENT_COUNT];
    uint64_t level_cnt[NUM_LEVELS];
    uint64_t comp_cnt[NUM_COMPS];
    uint64_t total_lines;
    size_t   unique_blocks;
    int64_t  byte_from;
    int64_t  byte_to;
    int64_t  ts_from;
    int64_t  ts_to;
    int      has_from;
    int      has_to;
    int64_t  base_sec;
    int64_t  window_sec;
    int      top_k;
    double   seek_ms;
} AnalysisSummary;

static inline int write_all_csvs(const char *out_dir, const AnalysisSummary *sum,
                                 const BlockStat *bstats, size_t nblocks,
                                 const EventStat *estats, const WinEntry *wins, size_t nwins,
                                 const BlockMap *maps, int nmaps, int write_matrix) {
    if (make_dir_p(out_dir) != 0) return -1;
    char path[1152];
    FILE *fp;

    snprintf(path, sizeof(path), "%s/event_counts.csv", out_dir);
    fp = fopen(path, "wb");
    if (!fp) return -1;
    fprintf(fp, "EventId,Count\n");
    for (int e = 0; e < EVENT_COUNT; ++e) {
        fprintf(fp, "%s,%llu\n", EVENT_NAMES[e], (unsigned long long)sum->event_cnt[e]);
    }
    fclose(fp);

    snprintf(path, sizeof(path), "%s/summary_counts.csv", out_dir);
    fp = fopen(path, "wb");
    if (!fp) return -1;
    fprintf(fp, "Category,Key,Count\n");
    for (int i = 0; i < NUM_LEVELS; ++i) {
        fprintf(fp, "Level,%s,%llu\n", LEVEL_NAMES[i], (unsigned long long)sum->level_cnt[i]);
    }
    for (int i = 0; i < NUM_COMPS; ++i) {
        fprintf(fp, "Component,%s,%llu\n", COMP_NAMES[i], (unsigned long long)sum->comp_cnt[i]);
    }
    fclose(fp);

    snprintf(path, sizeof(path), "%s/topk_events.csv", out_dir);
    fp = fopen(path, "wb");
    if (!fp) return -1;
    fprintf(fp, "Rank,EventId,Count\n");
    int ke = sum->top_k < NUM_EVENTS ? sum->top_k : NUM_EVENTS;
    for (int i = 0; i < ke; ++i) {
        if (estats[i].count == 0) break;
        fprintf(fp, "%d,%s,%llu\n", i + 1, EVENT_NAMES[estats[i].event_id],
                (unsigned long long)estats[i].count);
    }
    fclose(fp);

    snprintf(path, sizeof(path), "%s/topk_blocks.csv", out_dir);
    fp = fopen(path, "wb");
    if (!fp) return -1;
    fprintf(fp, "Rank,BlockId,TotalEvents\n");
    size_t kb = (size_t)sum->top_k < nblocks ? (size_t)sum->top_k : nblocks;
    for (size_t i = 0; i < kb; ++i) {
        fprintf(fp, "%zu,blk_%lld,%llu\n", i + 1, (long long)bstats[i].blk_id,
                (unsigned long long)bstats[i].total);
    }
    fclose(fp);

    snprintf(path, sizeof(path), "%s/time_windows.csv", out_dir);
    fp = fopen(path, "wb");
    if (!fp) return -1;
    fprintf(fp, "BucketId,StartTs,EndTs,TotalEvents,TopKEvents\n");
    for (size_t i = 0; i < nwins; ++i) {
        EventStat ws_ev[NUM_EVENTS];
        for (int e = 0; e < NUM_EVENTS; ++e) {
            ws_ev[e].event_id = e + 1;
            ws_ev[e].count = wins[i].counts[e];
        }
        qsort(ws_ev, NUM_EVENTS, sizeof(EventStat), cmp_event_stat_desc);
        char s_ts[32], e_ts[32];
        format_sec_to_ts(sum->base_sec + wins[i].bucket_idx * sum->window_sec, s_ts);
        format_sec_to_ts(sum->base_sec + (wins[i].bucket_idx + 1) * sum->window_sec, e_ts);
        fprintf(fp, "%lld,%s,%s,%llu,", (long long)wins[i].bucket_idx, s_ts, e_ts,
                (unsigned long long)wins[i].total);
        int kw = sum->top_k < NUM_EVENTS ? sum->top_k : NUM_EVENTS;
        int first = 1;
        for (int k = 0; k < kw; ++k) {
            if (ws_ev[k].count == 0) break;
            if (!first) fputc(';', fp);
            fprintf(fp, "%s:%llu", EVENT_NAMES[ws_ev[k].event_id], (unsigned long long)ws_ev[k].count);
            first = 0;
        }
        fputc('\n', fp);
    }
    fclose(fp);

    snprintf(path, sizeof(path), "%s/query_result.csv", out_dir);
    fp = fopen(path, "wb");
    if (!fp) return -1;
    char f_str[32] = "START", t_str[32] = "END";
    if (sum->has_from) format_packed_ts(sum->ts_from, f_str);
    if (sum->has_to) format_packed_ts(sum->ts_to, t_str);
    fprintf(fp, "FromTs,ToTs,ByteFrom,ByteTo,BytesRead,TotalEvents,UniqueBlocks,SeekMs\n");
    fprintf(fp, "%s,%s,%lld,%lld,%lld,%llu,%zu,%.3f\n",
            f_str, t_str, (long long)sum->byte_from, (long long)sum->byte_to,
            (long long)(sum->byte_to - sum->byte_from),
            (unsigned long long)sum->total_lines, sum->unique_blocks, sum->seek_ms);
    fclose(fp);

    if (write_matrix && maps && nmaps > 0) {
        snprintf(path, sizeof(path), "%s/event_occurrence_matrix.csv", out_dir);
        if (write_matrix_from_maps(path, maps, nmaps) != 0) return -1;
    }
    return 0;
}

static inline void compute_rollup(const BlockMap *maps, int nmaps, const WinMap *win_map,
                                  size_t total_blocks, BlockStat **out_bstats, size_t *out_nb,
                                  EventStat estats[NUM_EVENTS], WinEntry **out_wins, size_t *out_nw) {
    uint64_t col_totals[NUM_EVENTS] = {0};
    BlockStat *bstats = total_blocks > 0 ? (BlockStat *)malloc(total_blocks * sizeof(BlockStat)) : NULL;
    size_t bi = 0;
    for (int k = 0; k < nmaps; ++k) {
        const BlockMap *m = &maps[k];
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
    }
    for (int e = 0; e < NUM_EVENTS; ++e) {
        estats[e].event_id = e + 1;
        estats[e].count = col_totals[e];
    }
    qsort(estats, NUM_EVENTS, sizeof(EventStat), cmp_event_stat_desc);
    if (bstats && bi > 1) qsort(bstats, bi, sizeof(BlockStat), cmp_block_stat_desc);

    WinEntry *wins = win_map->size > 0 ? (WinEntry *)malloc(win_map->size * sizeof(WinEntry)) : NULL;
    size_t wi = 0;
    if (wins) {
        for (size_t i = 0; i < win_map->capacity; ++i) {
            if (win_map->entries[i].used) wins[wi++] = win_map->entries[i];
        }
        if (wi > 1) qsort(wins, wi, sizeof(WinEntry), cmp_win_entry_asc);
    }
    *out_bstats = bstats;
    *out_nb = bi;
    *out_wins = wins;
    *out_nw = wi;
}

#endif
