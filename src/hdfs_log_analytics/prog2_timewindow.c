#include "hdfs_common.h"
#include <omp.h>

#define CHUNK_SIZE (4 * 1024 * 1024)

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <log_file> <time_width_sec> [top_k] [threads] [out_csv]\n", argv[0]);
        return 1;
    }

    const char *log_path = argv[1];
    int64_t time_width = strtoll(argv[2], NULL, 10);
    int top_k = (argc >= 4) ? atoi(argv[3]) : 5;
    int num_threads = (argc >= 5) ? atoi(argv[4]) : omp_get_max_threads();
    const char *out_csv = (argc >= 6) ? argv[5] : "prog2_timewindow_out.csv";

    if (time_width <= 0) time_width = 3600;
    if (top_k < 1) top_k = 5;
    if (top_k > NUM_EVENTS) top_k = NUM_EVENTS;
    if (num_threads < 1) num_threads = 1;

    double t0 = now_sec();
    int64_t file_size = get_file_size(log_path);
    if (file_size < 0) {
        perror("fopen log_file");
        return 1;
    }
    int64_t base_sec = read_base_sec(log_path, file_size, 0);

    WinMap *local_maps = (WinMap *)calloc((size_t)num_threads, sizeof(WinMap));
    uint64_t *local_lines = (uint64_t *)calloc((size_t)num_threads, sizeof(uint64_t));
    if (!local_maps || !local_lines) return 1;
    for (int t = 0; t < num_threads; ++t) {
        if (win_map_init(&local_maps[t], 64) != 0) return 1;
    }

    int64_t num_chunks = file_size > 0 ? (file_size + CHUNK_SIZE - 1) / CHUNK_SIZE : 0;

    #pragma omp parallel num_threads(num_threads)
    {
        int tid = omp_get_thread_num();
        WinMap *wm = &local_maps[tid];
        char *buf = (char *)malloc(1 + CHUNK_SIZE + LINE_TAIL_GUARD + 1);
        FILE *fp = fopen(log_path, "rb");

        if (buf && fp) {
            #pragma omp for schedule(dynamic, 1)
            for (int64_t c = 0; c < num_chunks; ++c) {
                int64_t my_start = c * CHUNK_SIZE;
                int64_t my_end = my_start + CHUNK_SIZE;
                if (my_end > file_size) my_end = file_size;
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
                    if (buf[0] == '\n') pos = 1;
                    else {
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
                        local_lines[tid]++;
                        int64_t ts = 0;
                        if (parse_timestamp(cur, len, &ts)) {
                            int64_t diff = packed_ts_to_sec(ts) - base_sec;
                            int64_t bidx = (diff >= 0) ? (diff / time_width) : 0;
                            EventId ev = classify_hdfs_line(cur, len);
                            win_map_add(wm, bidx, ev);
                        }
                    }
                    pos = next_pos;
                }
            }
        }
        if (fp) fclose(fp);
        free(buf);
    }

    WinMap global;
    if (win_map_init(&global, 128) != 0) return 1;
    uint64_t total_lines = 0;
    for (int t = 0; t < num_threads; ++t) {
        win_map_merge(&global, &local_maps[t]);
        total_lines += local_lines[t];
        win_map_free(&local_maps[t]);
    }
    free(local_maps);
    free(local_lines);

    WinEntry *sorted = global.size > 0 ? (WinEntry *)malloc(global.size * sizeof(WinEntry)) : NULL;
    size_t nwin = 0;
    if (sorted) {
        for (size_t i = 0; i < global.capacity; ++i) {
            if (global.entries[i].used) sorted[nwin++] = global.entries[i];
        }
        if (nwin > 1) qsort(sorted, nwin, sizeof(WinEntry), cmp_win_entry_asc);
    }

    FILE *out = fopen(out_csv, "wb");
    if (!out) {
        perror("fopen out_csv");
        return 1;
    }
    fprintf(out, "BucketId,StartTs,EndTs,TotalEvents,TopKEvents\n");
    for (size_t i = 0; i < nwin; ++i) {
        EventStat es[NUM_EVENTS];
        for (int e = 0; e < NUM_EVENTS; ++e) {
            es[e].event_id = e + 1;
            es[e].count = sorted[i].counts[e];
        }
        qsort(es, NUM_EVENTS, sizeof(EventStat), cmp_event_stat_desc);
        char s_ts[32], e_ts[32];
        format_sec_to_ts(base_sec + sorted[i].bucket_idx * time_width, s_ts);
        format_sec_to_ts(base_sec + (sorted[i].bucket_idx + 1) * time_width, e_ts);
        fprintf(out, "%lld,%s,%s,%llu,", (long long)sorted[i].bucket_idx, s_ts, e_ts,
                (unsigned long long)sorted[i].total);
        int first = 1;
        for (int k = 0; k < top_k; ++k) {
            if (es[k].count == 0) break;
            if (!first) fputc(';', out);
            fprintf(out, "E%d:%llu", es[k].event_id, (unsigned long long)es[k].count);
            first = 0;
        }
        fputc('\n', out);
    }
    fclose(out);

    printf("Threads: %d | Width: %lld s | Lines: %llu | Windows: %zu | Time(ms): %.3f\n",
           num_threads, (long long)time_width, (unsigned long long)total_lines, nwin,
           (now_sec() - t0) * 1000.0);

    free(sorted);
    win_map_free(&global);
    return 0;
}
