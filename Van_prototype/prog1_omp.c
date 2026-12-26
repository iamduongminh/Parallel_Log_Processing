#include "hdfs_common.h"
#include <omp.h>

/*
 * Program 1 (Parallel OpenMP):
 *   Follows Spec.md section 5:
 *   1. Locate starting byte offset for time A using binary search (if A > 0).
 *   2. Each OpenMP thread has a local BlockMap and loads 4 MB chunks from the file.
 *   3. Each thread parses & counts sequentially within its chunk.
 *   4. If a chunk's first line is past time B, set stop_flag = 1 and preserve
 *      the shared file offset so other threads also stop loading further chunks.
 *   5. Merge thread-local maps into the global map, roll up rows/columns,
 *      output Top-K event types, Top-K blk_ids, and write CSV.
 *
 * Usage:
 *   prog1_omp <log_file> [threads] [out_csv] [top_k] [from_YYMMDDHHMMSS] [to_YYMMDDHHMMSS]
 */

#define CHUNK_SIZE (4 * 1024 * 1024) /* 4 MB chunk */
#define LINE_TAIL_GUARD 4096         /* extra read to finish the last line cleanly */

/* Read timestamp of the first complete line starting at or after `offset`. */
static int64_t peek_first_ts(FILE *fp, int64_t file_size, int64_t offset, int64_t *out_line_start) {
    if (offset >= file_size) return -1;
    if (file_seek64(fp, offset, SEEK_SET) != 0) return -1;

    char buf[2048];
    size_t n = fread(buf, 1, sizeof(buf), fp);
    if (n == 0) return -1;

    size_t start = 0;
    if (offset > 0) {
        const char *nl = (const char *)memchr(buf, '\n', n);
        if (!nl) return -1;
        start = (size_t)(nl - buf) + 1;
        if (start >= n) return -1;
    }

    int64_t ts = 0;
    if (!parse_timestamp(buf + start, n - start, &ts)) return -1;
    if (out_line_start) *out_line_start = offset + (int64_t)start;
    return ts;
}

/*
 * Binary search byte offset of the first line whose timestamp >= ts_from.
 * Assumes log timestamps are non-decreasing (true for HDFS.log).
 */
static int64_t find_start_offset(const char *path, int64_t file_size, int64_t ts_from) {
    if (ts_from <= 0 || file_size <= 0) return 0;

    FILE *fp = fopen(path, "rb");
    if (!fp) return 0;

    int64_t lo = 0;
    int64_t hi = file_size;
    while (hi - lo > (64 * 1024)) {
        int64_t mid = lo + (hi - lo) / 2;
        int64_t line_off = mid;
        int64_t ts = peek_first_ts(fp, file_size, mid, &line_off);
        if (ts < 0) {
            hi = mid;
            continue;
        }
        if (ts < ts_from) {
            lo = line_off;
        } else {
            hi = mid;
        }
    }

    /* Step back slightly to be safe against any minor jitter */
    int64_t start = (lo > 4096) ? (lo - 4096) : 0;
    if (start > 0) {
        int64_t line_off = start;
        if (peek_first_ts(fp, file_size, start, &line_off) >= 0) {
            start = line_off;
        }
    }

    fclose(fp);
    return start;
}

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr,
                "Usage: %s <log_file> [threads] [out_csv] [top_k] [from_YYMMDDHHMMSS] [to_YYMMDDHHMMSS]\n"
                "  Example: %s HDFS.log 8 out_omp.csv 10 081109203518 081109213518\n",
                argv[0], argv[0]);
        return 1;
    }

    const char *log_path = argv[1];
    int num_threads      = (argc >= 3) ? atoi(argv[2]) : omp_get_max_threads();
    const char *out_csv  = (argc >= 4) ? argv[3] : "prog1_omp_out.csv";
    int top_k            = (argc >= 5) ? atoi(argv[4]) : 10;
    int64_t ts_from      = (argc >= 6) ? _strtoi64(argv[5], NULL, 10) : 0;
    int64_t ts_to        = (argc >= 7) ? _strtoi64(argv[6], NULL, 10) : 0;

    if (num_threads < 1) num_threads = 1;
    if (top_k < 1) top_k = 10;
    int has_from = (ts_from > 0);
    int has_to   = (ts_to > 0);

    /* Phase: Init & determine file size + starting offset for time A */
    double t_init0 = now_sec();
    FILE *probe = fopen(log_path, "rb");
    if (!probe) {
        perror("fopen log_file");
        return 1;
    }
    file_seek64(probe, 0, SEEK_END);
    int64_t file_size = file_tell64(probe);
    fclose(probe);

    int64_t start_offset = has_from ? find_start_offset(log_path, file_size, ts_from) : 0;

    BlockMap global_map;
    if (block_map_init(&global_map, 65536) != 0) {
        fprintf(stderr, "Failed to initialize global BlockMap\n");
        return 1;
    }

    BlockMap *local_maps = (BlockMap *)calloc((size_t)num_threads, sizeof(BlockMap));
    if (!local_maps) {
        fprintf(stderr, "Failed to allocate local_maps\n");
        block_map_free(&global_map);
        return 1;
    }
    for (int t = 0; t < num_threads; ++t) {
        if (block_map_init(&local_maps[t], 16384) != 0) {
            fprintf(stderr, "Failed to initialize local map %d\n", t);
            return 1;
        }
    }
    double t_init1 = now_sec();

    /* Shared work cursor & early-stop flag */
    int64_t next_offset = start_offset;
    int stop_flag = 0;

    uint64_t total_lines = 0;
    uint64_t in_range_lines = 0;
    uint64_t matched_events = 0;
    uint64_t unknown_events = 0;
    uint64_t no_blk_lines = 0;
    uint64_t multi_distinct_blk_lines = 0;
    uint64_t multi_raw_blk_lines = 0;
    uint64_t chunks_processed = 0;

    double max_thread_io = 0.0;
    double max_thread_compute = 0.0;

    double t_par0 = now_sec();

    #pragma omp parallel num_threads(num_threads)
    {
        int tid = omp_get_thread_num();
        BlockMap *lm = &local_maps[tid];

        char *buf = (char *)malloc(1 + CHUNK_SIZE + LINE_TAIL_GUARD + 1);
        FILE *fp = fopen(log_path, "rb");

        uint64_t l_total = 0;
        uint64_t l_in_range = 0;
        uint64_t l_matched = 0;
        uint64_t l_unknown = 0;
        uint64_t l_no_blk = 0;
        uint64_t l_multi_dist = 0;
        uint64_t l_multi_raw = 0;
        uint64_t l_chunks = 0;
        double l_io = 0.0;
        double l_cmp = 0.0;

        if (buf && fp) {
            while (1) {
                int64_t my_start = 0;
                int64_t my_end = 0;
                int done = 0;

                /* Claim next 4 MB chunk; keep next_offset unchanged if stopped */
                #pragma omp critical(chunk_alloc)
                {
                    if (stop_flag || next_offset >= file_size) {
                        done = 1;
                    } else {
                        my_start = next_offset;
                        my_end = my_start + CHUNK_SIZE;
                        if (my_end > file_size) my_end = file_size;
                        next_offset = my_end;
                    }
                }
                if (done) break;

                l_chunks++;

                /* Load 4 MB chunk (+1 leading byte if my_start > 0 to check exact '\n' boundary) */
                double io0 = now_sec();
                int64_t lead = (my_start > 0) ? 1 : 0;
                int64_t read_off = my_start - lead;
                int64_t read_len = lead + (my_end - my_start) + LINE_TAIL_GUARD;
                if (read_off + read_len > file_size) {
                    read_len = file_size - read_off;
                }
                file_seek64(fp, read_off, SEEK_SET);
                size_t got = fread(buf, 1, (size_t)read_len, fp);
                double io1 = now_sec();
                l_io += (io1 - io0);

                if (got == 0) continue;
                buf[got] = '\0';

                double cmp0 = now_sec();
                size_t chunk_span = (size_t)lead + (size_t)(my_end - my_start);
                if (chunk_span > got) chunk_span = got;

                /* Align start to next complete line: if byte before my_start is '\n', don't skip! */
                size_t pos = 0;
                if (lead) {
                    if (buf[0] == '\n') {
                        pos = 1;
                    } else {
                        const char *nl = (const char *)memchr(buf + 1, '\n', got - 1);
                        if (!nl) {
                            l_cmp += (now_sec() - cmp0);
                            continue;
                        }
                        pos = (size_t)(nl - buf) + 1;
                    }
                    if (pos >= chunk_span) {
                        l_cmp += (now_sec() - cmp0);
                        continue;
                    }
                }

                /* Check first line of this chunk against upper bound B */
                if (has_to && pos < got) {
                    const char *nl = (const char *)memchr(buf + pos, '\n', got - pos);
                    size_t flen = nl ? (size_t)(nl - (buf + pos)) : (got - pos);
                    int64_t first_ts = 0;
                    if (parse_timestamp(buf + pos, flen, &first_ts) && first_ts > ts_to) {
                        #pragma omp atomic write
                        stop_flag = 1;
                        l_cmp += (now_sec() - cmp0);
                        break;
                    }
                }

                /* Process every line whose start offset is < chunk_span */
                while (pos < chunk_span && pos < got) {
                    const char *cur = buf + pos;
                    const char *nl = (const char *)memchr(cur, '\n', got - pos);
                    size_t len = nl ? (size_t)(nl - cur) : (got - pos);
                    size_t next_pos = nl ? (pos + len + 1) : got;

                    if (len > 0 && cur[len - 1] == '\r') len--;

                    if (len > 0) {
                        l_total++;
                        int64_t ts = 0;
                        int ts_ok = parse_timestamp(cur, len, &ts);
                        if (ts_ok) {
                            if (has_from && ts < ts_from) {
                                pos = next_pos;
                                continue;
                            }
                            if (has_to && ts > ts_to) {
                                #pragma omp atomic write
                                stop_flag = 1;
                                break;
                            }
                        }

                        l_in_range++;
                        EventId ev = classify_hdfs_line(cur, len);
                        if (ev == E_UNKNOWN) {
                            l_unknown++;
                        } else {
                            int64_t blk_ids[8];
                            int raw_occ = 0;
                            int ndist = find_block_ids(cur, len, blk_ids, 8, &raw_occ);
                            if (ndist == 0) {
                                l_no_blk++;
                            } else {
                                if (raw_occ >= 2) l_multi_raw++;
                                if (ndist >= 2) l_multi_dist++;
                                for (int b = 0; b < ndist; ++b) {
                                    block_map_add(lm, blk_ids[b], ev);
                                    l_matched++;
                                }
                            }
                        }
                    }

                    pos = next_pos;
                }
                double cmp1 = now_sec();
                l_cmp += (cmp1 - cmp0);
            }
        }

        if (fp) fclose(fp);
        free(buf);

        /* Merge thread-local statistics into global counters */
        #pragma omp critical(stats_merge)
        {
            total_lines += l_total;
            in_range_lines += l_in_range;
            matched_events += l_matched;
            unknown_events += l_unknown;
            no_blk_lines += l_no_blk;
            multi_distinct_blk_lines += l_multi_dist;
            multi_raw_blk_lines += l_multi_raw;
            chunks_processed += l_chunks;
            if (l_io > max_thread_io) max_thread_io = l_io;
            if (l_cmp > max_thread_compute) max_thread_compute = l_cmp;
        }
    }

    double t_par1 = now_sec();

    /* Merge all thread-local BlockMaps into global_map */
    double t_merge0 = now_sec();
    for (int t = 0; t < num_threads; ++t) {
        if (block_map_merge(&global_map, &local_maps[t]) != 0) {
            fprintf(stderr, "Failed to merge local map %d\n", t);
            return 1;
        }
        block_map_free(&local_maps[t]);
    }
    free(local_maps);
    double t_merge1 = now_sec();

    double t_rollup = 0.0;
    printf("\n=== PROG 1 PARALLEL (OpenMP) SUMMARY ===\n");
    printf("File                       : %s\n", log_path);
    printf("Threads                    : %d\n", num_threads);
    printf("Chunks processed (4 MB)    : %llu\n", (unsigned long long)chunks_processed);
    printf("Start byte offset          : %lld\n", (long long)start_offset);
    if (has_from || has_to) {
        char a_str[16] = "START", b_str[16] = "END";
        if (has_from) format_packed_ts(ts_from, a_str);
        if (has_to)   format_packed_ts(ts_to, b_str);
        printf("Time window                : [%s, %s]\n", a_str, b_str);
    } else {
        printf("Time window                : ALL\n");
    }
    printf("Total lines scanned        : %llu\n", (unsigned long long)total_lines);
    printf("Lines in time range        : %llu\n", (unsigned long long)in_range_lines);
    printf("Distinct blk_ids           : %zu\n", global_map.size);
    printf("Matched (blk, event) pairs : %llu\n", (unsigned long long)matched_events);
    printf("Unknown event lines        : %llu\n", (unsigned long long)unknown_events);
    printf("Lines without blk_id       : %llu\n", (unsigned long long)no_blk_lines);
    printf("Lines w/ >=2 raw blk_      : %llu\n", (unsigned long long)multi_raw_blk_lines);
    printf("Lines w/ >=2 distinct blk_ : %llu\n", (unsigned long long)multi_distinct_blk_lines);

    print_rollup_topk(&global_map, top_k, &t_rollup);

    double t_wr0 = now_sec();
    int wr_rc = write_block_map_csv(out_csv, &global_map);
    double t_wr1 = now_sec();

    double t_init = t_init1 - t_init0;
    double t_par = t_par1 - t_par0;
    double t_merge = t_merge1 - t_merge0;
    double t_write = t_wr1 - t_wr0;
    double t_total = t_init + t_par + t_merge + t_rollup + t_write;

    printf("\n--- Timing Breakdown ---\n");
    printf("T_init        : %.6f s\n", t_init);
    printf("T_parallel    : %.6f s (max thread IO=%.6f s, max thread compute=%.6f s)\n",
           t_par, max_thread_io, max_thread_compute);
    printf("T_merge       : %.6f s\n", t_merge);
    printf("T_rollup_topk : %.6f s\n", t_rollup);
    printf("T_write       : %.6f s (%s)\n", t_write, wr_rc == 0 ? out_csv : "FAILED");
    printf("T_total       : %.6f s\n", t_total);

    block_map_free(&global_map);
    return wr_rc == 0 ? 0 : 1;
}
