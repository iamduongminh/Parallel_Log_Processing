#include "hdfs_common.h"
#include <omp.h>

/*
 * Program 2 (Time-Window Statistics, OpenMP with configurable threads):
 *   Given time_width (in seconds, e.g., 3600 for 1 hour), partitions the log
 *   into fixed windows [t0 + i*W, t0 + (i+1)*W).
 *   For each window, counts total events and computes Top-K event types.
 *
 * Usage:
 *   prog2_timewindow <log_file> <time_width_sec> [top_k] [threads] [out_csv]
 */

#define CHUNK_SIZE (4 * 1024 * 1024)
#define LINE_TAIL_GUARD 4096

typedef struct {
    int64_t  bucket_idx; /* (sec - base_sec) / time_width */
    uint64_t total;
    uint32_t counts[NUM_EVENTS];
    uint8_t  used;
} WinEntry;

typedef struct {
    WinEntry *entries;
    size_t capacity;
    size_t size;
} WinMap;

static int win_map_init(WinMap *m, size_t cap) {
    size_t c = 64;
    while (c < cap) c <<= 1;
    m->entries = (WinEntry *)calloc(c, sizeof(WinEntry));
    if (!m->entries) return -1;
    m->capacity = c;
    m->size = 0;
    return 0;
}

static void win_map_free(WinMap *m) {
    free(m->entries);
    m->entries = NULL;
    m->capacity = 0;
    m->size = 0;
}

static int win_map_grow(WinMap *m) {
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

static int win_map_add(WinMap *m, int64_t bidx, EventId ev) {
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

static int win_map_merge(WinMap *dst, const WinMap *src) {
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
                goto next_entry;
            }
            idx = (idx + 1) & mask;
        }
        dst->entries[idx] = *s;
        dst->size++;
    next_entry:;
    }
    return 0;
}

static int cmp_win_entry_asc(const void *a, const void *b) {
    const WinEntry *wa = (const WinEntry *)a;
    const WinEntry *wb = (const WinEntry *)b;
    if (wa->bucket_idx < wb->bucket_idx) return -1;
    if (wa->bucket_idx > wb->bucket_idx) return 1;
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr,
                "Usage: %s <log_file> <time_width_sec> [top_k] [threads] [out_csv]\n"
                "  Example: %s HDFS.log 3600 5 8 prog2_out.csv\n",
                argv[0], argv[0]);
        return 1;
    }

    const char *log_path = argv[1];
    int64_t time_width   = _strtoi64(argv[2], NULL, 10);
    int top_k            = (argc >= 4) ? atoi(argv[3]) : 5;
    int num_threads      = (argc >= 5) ? atoi(argv[4]) : omp_get_max_threads();
    const char *out_csv  = (argc >= 6) ? argv[5] : "prog2_timewindow_out.csv";

    if (time_width <= 0) time_width = 3600;
    if (top_k < 1) top_k = 5;
    if (top_k > NUM_EVENTS) top_k = NUM_EVENTS;
    if (num_threads < 1) num_threads = 1;

    double t_init0 = now_sec();
    FILE *probe = fopen(log_path, "rb");
    if (!probe) {
        perror("fopen log_file");
        return 1;
    }
    file_seek64(probe, 0, SEEK_END);
    int64_t file_size = file_tell64(probe);
    file_seek64(probe, 0, SEEK_SET);

    char head[1024];
    size_t hn = fread(head, 1, sizeof(head), probe);
    fclose(probe);

    int64_t base_packed = 0;
    if (!parse_timestamp(head, hn, &base_packed)) {
        fprintf(stderr, "Failed to parse first line timestamp\n");
        return 1;
    }
    int64_t base_sec = packed_ts_to_sec(base_packed);

    WinMap *local_maps = (WinMap *)calloc((size_t)num_threads, sizeof(WinMap));
    for (int t = 0; t < num_threads; ++t) {
        win_map_init(&local_maps[t], 128);
    }
    double t_init1 = now_sec();

    int64_t next_offset = 0;
    uint64_t total_lines = 0;

    double t_par0 = now_sec();
    #pragma omp parallel num_threads(num_threads)
    {
        int tid = omp_get_thread_num();
        WinMap *lm = &local_maps[tid];
        char *buf = (char *)malloc(1 + CHUNK_SIZE + LINE_TAIL_GUARD + 1);
        FILE *fp = fopen(log_path, "rb");
        uint64_t l_total = 0;

        if (buf && fp) {
            while (1) {
                int64_t my_start = 0, my_end = 0;
                int done = 0;
                #pragma omp critical(w_chunk)
                {
                    if (next_offset >= file_size) {
                        done = 1;
                    } else {
                        my_start = next_offset;
                        my_end = my_start + CHUNK_SIZE;
                        if (my_end > file_size) my_end = file_size;
                        next_offset = my_end;
                    }
                }
                if (done) break;

                int64_t lead = (my_start > 0) ? 1 : 0;
                int64_t read_off = my_start - lead;
                int64_t read_len = lead + (my_end - my_start) + LINE_TAIL_GUARD;
                if (read_off + read_len > file_size) read_len = file_size - read_off;
                file_seek64(fp, read_off, SEEK_SET);
                size_t got = fread(buf, 1, (size_t)read_len, fp);
                if (got == 0) continue;

                size_t chunk_span = (size_t)lead + (size_t)(my_end - my_start);
                if (chunk_span > got) chunk_span = got;

                size_t pos = 0;
                if (lead) {
                    if (buf[0] == '\n') {
                        pos = 1;
                    } else {
                        const char *nl = (const char *)memchr(buf + 1, '\n', got - 1);
                        if (!nl) continue;
                        pos = (size_t)(nl - buf) + 1;
                    }
                    if (pos >= chunk_span) continue;
                }

                while (pos < chunk_span && pos < got) {
                    const char *cur = buf + pos;
                    const char *nl = (const char *)memchr(cur, '\n', got - pos);
                    size_t len = nl ? (size_t)(nl - cur) : (got - pos);
                    size_t next_pos = nl ? (pos + len + 1) : got;
                    if (len > 0 && cur[len - 1] == '\r') len--;

                    if (len > 0) {
                        int64_t ts = 0;
                        if (parse_timestamp(cur, len, &ts)) {
                            int64_t sec = packed_ts_to_sec(ts);
                            int64_t bidx = (sec >= base_sec) ? (sec - base_sec) / time_width : 0;
                            EventId ev = classify_hdfs_line(cur, len);
                            win_map_add(lm, bidx, ev);
                            l_total++;
                        }
                    }
                    pos = next_pos;
                }
            }
        }
        if (fp) fclose(fp);
        free(buf);

        #pragma omp atomic
        total_lines += l_total;
    }
    double t_par1 = now_sec();

    double t_merge0 = now_sec();
    WinMap global;
    win_map_init(&global, 256);
    for (int t = 0; t < num_threads; ++t) {
        win_map_merge(&global, &local_maps[t]);
        win_map_free(&local_maps[t]);
    }
    free(local_maps);

    WinEntry *sorted = (WinEntry *)malloc(global.size * sizeof(WinEntry));
    size_t nwin = 0;
    for (size_t i = 0; i < global.capacity; ++i) {
        if (global.entries[i].used) sorted[nwin++] = global.entries[i];
    }
    qsort(sorted, nwin, sizeof(WinEntry), cmp_win_entry_asc);
    double t_merge1 = now_sec();

    double t_wr0 = now_sec();
    FILE *out = fopen(out_csv, "wb");
    if (!out) {
        perror("fopen out_csv");
        return 1;
    }
    fprintf(out, "WindowIndex,StartOffsetSec,EndOffsetSec,TotalEvents,TopKEvents\n");
    for (size_t i = 0; i < nwin; ++i) {
        EventStat es[NUM_EVENTS];
        for (int e = 0; e < NUM_EVENTS; ++e) {
            es[e].event_id = e + 1;
            es[e].count = sorted[i].counts[e];
        }
        qsort(es, NUM_EVENTS, sizeof(EventStat), cmp_event_stat_desc);

        int64_t ws = sorted[i].bucket_idx * time_width;
        int64_t we = ws + time_width;
        fprintf(out, "%lld,%lld,%lld,%llu,\"",
                (long long)sorted[i].bucket_idx,
                (long long)ws, (long long)we,
                (unsigned long long)sorted[i].total);
        for (int k = 0; k < top_k; ++k) {
            if (es[k].count == 0) break;
            if (k > 0) fprintf(out, "; ");
            fprintf(out, "E%d:%llu", es[k].event_id, (unsigned long long)es[k].count);
        }
        fprintf(out, "\"\n");
    }
    fclose(out);
    double t_wr1 = now_sec();

    printf("=== PROG 2 TIME-WINDOW SUMMARY ===\n");
    printf("File        : %s\n", log_path);
    printf("Threads     : %d\n", num_threads);
    printf("Time width  : %lld s\n", (long long)time_width);
    printf("Total lines : %llu\n", (unsigned long long)total_lines);
    printf("Windows     : %zu\n", nwin);
    printf("T_init      : %.6f s\n", t_init1 - t_init0);
    printf("T_parallel  : %.6f s\n", t_par1 - t_par0);
    printf("T_merge     : %.6f s\n", t_merge1 - t_merge0);
    printf("T_write     : %.6f s (%s)\n", t_wr1 - t_wr0, out_csv);
    printf("T_total     : %.6f s\n", (t_init1 - t_init0) + (t_par1 - t_par0) + (t_merge1 - t_merge0) + (t_wr1 - t_wr0));

    free(sorted);
    win_map_free(&global);
    return 0;
}
