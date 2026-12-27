#include "hdfs_common.h"
#include <omp.h>

static void process_line(const char *cur, size_t len, int64_t base_sec, int64_t window_sec,
                         BlockMap *bmap, WinMap *wmap, uint64_t event_cnt[EVENT_COUNT],
                         uint64_t level_cnt[NUM_LEVELS], uint64_t comp_cnt[NUM_COMPS],
                         uint64_t *total_lines) {
    if (len == 0) return;
    (*total_lines)++;

    int64_t ts = 0;
    int has_ts = parse_timestamp(cur, len, &ts);
    int lvl = 0, cmp = 0;
    const char *content = NULL;
    size_t clen = 0;
    parse_line_header(cur, len, &lvl, &cmp, &content, &clen);
    level_cnt[lvl]++;
    comp_cnt[cmp]++;
    EventId ev = classify_hdfs_content(content, clen);
    event_cnt[ev]++;
    if (has_ts) {
        int64_t diff = packed_ts_to_sec(ts) - base_sec;
        int64_t bidx = (diff >= 0) ? (diff / window_sec) : 0;
        win_map_add(wmap, bidx, ev);
    }
    if (ev != E_UNKNOWN) {
        int64_t blk_ids[8];
        int raw_occ = 0;
        int ndist = find_block_ids(cur, len, blk_ids, 8, &raw_occ);
        for (int b = 0; b < ndist; ++b) block_map_add(bmap, blk_ids[b], ev);
    }
}

static void process_mmap_slice(const char *data, int64_t range_start, int64_t range_end,
                               int64_t my_start, int64_t my_end,
                               int64_t base_sec, int64_t window_sec,
                               BlockMap *bmap, WinMap *wmap, uint64_t event_cnt[EVENT_COUNT],
                               uint64_t level_cnt[NUM_LEVELS], uint64_t comp_cnt[NUM_COMPS],
                               uint64_t *total_lines) {
    if (my_start >= my_end) return;
    int64_t pos = my_start;
    if (my_start > range_start && data[my_start - 1] != '\n') {
        const char *nl = (const char *)memchr(data + my_start, '\n', (size_t)(range_end - my_start));
        if (!nl) return;
        pos = (int64_t)(nl - data) + 1;
        if (pos >= my_end) return;
    }
    while (pos < my_end) {
        const char *cur = data + pos;
        const char *nl = (const char *)memchr(cur, '\n', (size_t)(range_end - pos));
        size_t len = nl ? (size_t)(nl - cur) : (size_t)(range_end - pos);
        int64_t next_pos = nl ? (pos + (int64_t)len + 1) : range_end;
        if (len > 0 && cur[len - 1] == '\r') len--;
        process_line(cur, len, base_sec, window_sec, bmap, wmap,
                     event_cnt, level_cnt, comp_cnt, total_lines);
        pos = next_pos;
    }
}

static void process_stream_chunk(FILE *fp, char *buf, int64_t range_start, int64_t range_end,
                                 int64_t my_start, int64_t my_end,
                                 int64_t base_sec, int64_t window_sec,
                                 BlockMap *bmap, WinMap *wmap, uint64_t event_cnt[EVENT_COUNT],
                                 uint64_t level_cnt[NUM_LEVELS], uint64_t comp_cnt[NUM_COMPS],
                                 uint64_t *total_lines, double *io_acc) {
    if (my_start >= my_end) return;
    int64_t lead = (my_start > range_start) ? 1 : 0;
    int64_t read_off = my_start - lead;
    int64_t read_len = lead + (my_end - my_start) + LINE_TAIL_GUARD;
    if (read_off + read_len > range_end) read_len = range_end - read_off;

    double io0 = now_sec();
    file_seek64(fp, read_off, SEEK_SET);
    size_t got = fread(buf, 1, (size_t)read_len, fp);
    *io_acc += now_sec() - io0;
    if (got == 0) return;

    size_t chunk_span = (size_t)lead + (size_t)(my_end - my_start);
    if (chunk_span > got) chunk_span = got;

    size_t pos = 0;
    if (lead) {
        if (buf[0] == '\n') {
            pos = 1;
        } else {
            const char *nl = (const char *)memchr(buf + 1, '\n', got - 1);
            if (!nl) return;
            pos = (size_t)(nl - buf) + 1;
        }
        if (pos >= chunk_span) return;
    }

    while (pos < chunk_span && pos < got) {
        const char *cur = buf + pos;
        const char *nl = (const char *)memchr(cur, '\n', got - pos);
        size_t len = nl ? (size_t)(nl - cur) : (got - pos);
        size_t next_pos = nl ? (pos + len + 1) : got;
        if (len > 0 && cur[len - 1] == '\r') len--;
        process_line(cur, len, base_sec, window_sec, bmap, wmap,
                     event_cnt, level_cnt, comp_cnt, total_lines);
        pos = next_pos;
    }
}

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <log_file> [--threads T] [--method static|dynamic|guided] [--io stream|mmap] [--chunk-mb M] [--k K] [--window W] [--from TS] [--to TS] [--out-dir DIR] [--write-matrix] [--bench] [--label L]\n", argv[0]);
        return 1;
    }

    const char *log_path = argv[1];
    const char *method = "static";
    const char *io_mode = "stream";
    const char *out_dir = NULL;
    const char *label = "dataset";
    int num_threads = omp_get_max_threads();
    int chunk_mb = DEFAULT_CHUNK_MB;
    int top_k = 10;
    int64_t window_sec = 3600;
    int64_t ts_from = 0, ts_to = 0;
    int has_from = 0, has_to = 0;
    int write_matrix = 0, bench = 0;

    for (int i = 2; i < argc; ++i) {
        if (strcmp(argv[i], "--threads") == 0 && i + 1 < argc) num_threads = atoi(argv[++i]);
        else if (strcmp(argv[i], "--method") == 0 && i + 1 < argc) method = argv[++i];
        else if (strcmp(argv[i], "--io") == 0 && i + 1 < argc) io_mode = argv[++i];
        else if (strcmp(argv[i], "--chunk-mb") == 0 && i + 1 < argc) chunk_mb = atoi(argv[++i]);
        else if (strcmp(argv[i], "--k") == 0 && i + 1 < argc) top_k = atoi(argv[++i]);
        else if (strcmp(argv[i], "--window") == 0 && i + 1 < argc) window_sec = strtoll(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--from") == 0 && i + 1 < argc) has_from = parse_cli_ts(argv[++i], &ts_from);
        else if (strcmp(argv[i], "--to") == 0 && i + 1 < argc) has_to = parse_cli_ts(argv[++i], &ts_to);
        else if (strcmp(argv[i], "--out-dir") == 0 && i + 1 < argc) out_dir = argv[++i];
        else if (strcmp(argv[i], "--label") == 0 && i + 1 < argc) label = argv[++i];
        else if (strcmp(argv[i], "--write-matrix") == 0) write_matrix = 1;
        else if (strcmp(argv[i], "--bench") == 0) bench = 1;
    }
    if (num_threads < 1) num_threads = 1;
    if (chunk_mb < 1) chunk_mb = 1;
    if (top_k < 1) top_k = 10;
    if (window_sec < 1) window_sec = 3600;
    int use_mmap = (strcmp(io_mode, "mmap") == 0);
    int sched_mode = 0;
    if (strcmp(method, "dynamic") == 0) sched_mode = 1;
    else if (strcmp(method, "guided") == 0) sched_mode = 2;

    int64_t file_size = get_file_size(log_path);
    if (file_size < 0) {
        perror("fopen log_file");
        return 1;
    }

    double t_all0 = now_sec();
    double t_seek0 = now_sec();
    int64_t range_start = 0, range_end = file_size;
    find_time_byte_range(log_path, file_size, ts_from, has_from, ts_to, has_to, &range_start, &range_end);
    int64_t base_sec = read_base_sec(log_path, file_size, range_start);
    double seek_ms = (now_sec() - t_seek0) * 1000.0;

    int64_t range_bytes = range_end - range_start;
    int64_t chunk_bytes = (int64_t)chunk_mb * 1024LL * 1024LL;
    int64_t num_chunks = range_bytes > 0 ? (range_bytes + chunk_bytes - 1) / chunk_bytes : 0;

    MappedFile mf;
    double mmap_ms = 0.0;
    if (use_mmap) {
        double m0 = now_sec();
        if (mmap_open(log_path, &mf) != 0) {
            perror("mmap_open");
            return 1;
        }
        mmap_ms = (now_sec() - m0) * 1000.0;
    }

    BlockMap *local_bmaps = (BlockMap *)calloc((size_t)num_threads, sizeof(BlockMap));
    WinMap *local_wmaps = (WinMap *)calloc((size_t)num_threads, sizeof(WinMap));
    uint64_t (*local_ev)[EVENT_COUNT] = calloc((size_t)num_threads, sizeof(*local_ev));
    uint64_t (*local_lvl)[NUM_LEVELS] = calloc((size_t)num_threads, sizeof(*local_lvl));
    uint64_t (*local_cmp)[NUM_COMPS] = calloc((size_t)num_threads, sizeof(*local_cmp));
    uint64_t *local_lines = (uint64_t *)calloc((size_t)num_threads, sizeof(uint64_t));
    double *local_io = (double *)calloc((size_t)num_threads, sizeof(double));
    if (!local_bmaps || !local_wmaps || !local_ev || !local_lvl || !local_cmp || !local_lines || !local_io) {
        fprintf(stderr, "Allocation failed\n");
        return 1;
    }
    for (int t = 0; t < num_threads; ++t) {
        if (block_map_init(&local_bmaps[t], 16384) != 0 || win_map_init(&local_wmaps[t], 64) != 0) {
            fprintf(stderr, "Map init failed\n");
            return 1;
        }
    }

    double t_par0 = now_sec();
    #pragma omp parallel num_threads(num_threads)
    {
        int tid = omp_get_thread_num();
        BlockMap *bm = &local_bmaps[tid];
        WinMap *wm = &local_wmaps[tid];
        uint64_t *evc = local_ev[tid];
        uint64_t *lvlc = local_lvl[tid];
        uint64_t *cmpc = local_cmp[tid];
        uint64_t *lc = &local_lines[tid];
        double *lio = &local_io[tid];

        char *buf = NULL;
        FILE *fp = NULL;
        if (!use_mmap) {
            buf = (char *)malloc(1 + (size_t)chunk_bytes + LINE_TAIL_GUARD + 1);
            fp = fopen(log_path, "rb");
        }

        if (use_mmap || (buf && fp)) {
            if (sched_mode == 0) {
                int64_t s = range_start + (range_bytes * tid) / num_threads;
                int64_t e = range_start + (range_bytes * (tid + 1)) / num_threads;
                if (use_mmap) {
                    process_mmap_slice(mf.data, range_start, range_end, s, e,
                                       base_sec, window_sec, bm, wm, evc, lvlc, cmpc, lc);
                } else {
                    for (int64_t pos = s; pos < e; pos += chunk_bytes) {
                        int64_t ce = pos + chunk_bytes;
                        if (ce > e) ce = e;
                        process_stream_chunk(fp, buf, range_start, range_end, pos, ce,
                                             base_sec, window_sec, bm, wm, evc, lvlc, cmpc, lc, lio);
                    }
                }
            } else if (sched_mode == 1) {
                #pragma omp for schedule(dynamic, 1)
                for (int64_t c = 0; c < num_chunks; ++c) {
                    int64_t s = range_start + c * chunk_bytes;
                    int64_t e = s + chunk_bytes;
                    if (e > range_end) e = range_end;
                    if (use_mmap) {
                        process_mmap_slice(mf.data, range_start, range_end, s, e,
                                           base_sec, window_sec, bm, wm, evc, lvlc, cmpc, lc);
                    } else {
                        process_stream_chunk(fp, buf, range_start, range_end, s, e,
                                             base_sec, window_sec, bm, wm, evc, lvlc, cmpc, lc, lio);
                    }
                }
            } else {
                #pragma omp for schedule(guided)
                for (int64_t c = 0; c < num_chunks; ++c) {
                    int64_t s = range_start + c * chunk_bytes;
                    int64_t e = s + chunk_bytes;
                    if (e > range_end) e = range_end;
                    if (use_mmap) {
                        process_mmap_slice(mf.data, range_start, range_end, s, e,
                                           base_sec, window_sec, bm, wm, evc, lvlc, cmpc, lc);
                    } else {
                        process_stream_chunk(fp, buf, range_start, range_end, s, e,
                                             base_sec, window_sec, bm, wm, evc, lvlc, cmpc, lc, lio);
                    }
                }
            }
        }

        if (fp) fclose(fp);
        free(buf);
    }
    double t_par = now_sec() - t_par0;

    if (use_mmap) mmap_close(&mf);

    double t_m0 = now_sec();
    BlockMap global_bmap;
    WinMap global_wmap;
    if (block_map_init(&global_bmap, 65536) != 0 || win_map_init(&global_wmap, 128) != 0) {
        fprintf(stderr, "Global map init failed\n");
        return 1;
    }
    uint64_t event_cnt[EVENT_COUNT] = {0};
    uint64_t level_cnt[NUM_LEVELS] = {0};
    uint64_t comp_cnt[NUM_COMPS] = {0};
    uint64_t total_lines = 0;
    double max_io = 0.0;

    for (int t = 0; t < num_threads; ++t) {
        block_map_merge(&global_bmap, &local_bmaps[t]);
        win_map_merge(&global_wmap, &local_wmaps[t]);
        for (int e = 0; e < EVENT_COUNT; ++e) event_cnt[e] += local_ev[t][e];
        for (int i = 0; i < NUM_LEVELS; ++i) level_cnt[i] += local_lvl[t][i];
        for (int i = 0; i < NUM_COMPS; ++i) comp_cnt[i] += local_cmp[t][i];
        total_lines += local_lines[t];
        if (local_io[t] > max_io) max_io = local_io[t];
        block_map_free(&local_bmaps[t]);
        win_map_free(&local_wmaps[t]);
    }
    free(local_bmaps);
    free(local_wmaps);
    free(local_ev);
    free(local_lvl);
    free(local_cmp);
    free(local_lines);
    free(local_io);
    double t_merge_ms = (now_sec() - t_m0) * 1000.0;

    double t_k0 = now_sec();
    BlockStat *bstats = NULL;
    size_t nblocks = 0;
    EventStat estats[NUM_EVENTS];
    WinEntry *wins = NULL;
    size_t nwins = 0;
    compute_rollup(&global_bmap, 1, &global_wmap, global_bmap.size, &bstats, &nblocks, estats, &wins, &nwins);
    double t_topk_ms = (now_sec() - t_k0) * 1000.0;
    double t_total_ms = (now_sec() - t_all0) * 1000.0;

    double t_io_ms, t_comp_ms;
    if (use_mmap) {
        t_io_ms = mmap_ms + seek_ms;
        t_comp_ms = t_par * 1000.0;
    } else {
        double io_part = (max_io < t_par) ? max_io : t_par;
        t_io_ms = io_part * 1000.0 + seek_ms;
        t_comp_ms = (t_par - io_part) * 1000.0;
    }

    if (out_dir) {
        AnalysisSummary sum;
        memset(&sum, 0, sizeof(sum));
        memcpy(sum.event_cnt, event_cnt, sizeof(event_cnt));
        memcpy(sum.level_cnt, level_cnt, sizeof(level_cnt));
        memcpy(sum.comp_cnt, comp_cnt, sizeof(comp_cnt));
        sum.total_lines = total_lines;
        sum.unique_blocks = global_bmap.size;
        sum.byte_from = range_start;
        sum.byte_to = range_end;
        sum.ts_from = ts_from;
        sum.ts_to = ts_to;
        sum.has_from = has_from;
        sum.has_to = has_to;
        sum.base_sec = base_sec;
        sum.window_sec = window_sec;
        sum.top_k = top_k;
        sum.seek_ms = seek_ms;
        if (write_all_csvs(out_dir, &sum, bstats, nblocks, estats, wins, nwins, &global_bmap, 1, write_matrix) != 0) {
            fprintf(stderr, "Failed writing outputs to %s\n", out_dir);
            return 1;
        }
    }

    if (bench) {
        printf("%s,%s,%s,%d,%lld,%llu,%zu,%.3f,%.3f,%.3f,%.3f,%.3f\n",
               label, method, io_mode, num_threads, (long long)range_bytes,
               (unsigned long long)total_lines, global_bmap.size,
               t_io_ms, t_comp_ms, t_merge_ms, t_topk_ms, t_total_ms);
    } else {
        printf("Mode: %s | IO: %s | Threads: %d | Bytes: %lld | Lines: %llu | Blocks: %zu | Windows: %zu\n",
               method, io_mode, num_threads, (long long)range_bytes,
               (unsigned long long)total_lines, global_bmap.size, nwins);
        printf("Time(ms): io=%.3f compute=%.3f merge=%.3f topk=%.3f total=%.3f\n",
               t_io_ms, t_comp_ms, t_merge_ms, t_topk_ms, t_total_ms);
        printf("DONE\n");
    }

    free(bstats);
    free(wins);
    win_map_free(&global_wmap);
    block_map_free(&global_bmap);
    return 0;
}
