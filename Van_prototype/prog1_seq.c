#include "hdfs_common.h"

/*
 * Program 1 (Sequential):
 *   Count occurrences of E1..E29 per blk_id within optional time range [A, B].
 *   Roll up by rows (blk_id) and columns (event type), report Top-K, write CSV.
 *   Also detects and reports lines containing >= 2 blk_ids.
 *
 * Usage:
 *   prog1_seq <log_file> [out_csv] [top_k] [from_YYMMDDHHMMSS] [to_YYMMDDHHMMSS]
 *   Use 0 for from/to to disable that bound (scan all).
 */

#define IO_BUF_SIZE (4 * 1024 * 1024) /* 4 MB read buffer */

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr,
                "Usage: %s <log_file> [out_csv] [top_k] [from_YYMMDDHHMMSS] [to_YYMMDDHHMMSS]\n"
                "  Example: %s HDFS.log out_seq.csv 10 081109203518 081109213518\n"
                "  Use 0 (or omit) for from/to to scan full file.\n",
                argv[0], argv[0]);
        return 1;
    }

    const char *log_path = argv[1];
    const char *out_csv  = (argc >= 3) ? argv[2] : "prog1_seq_out.csv";
    int top_k            = (argc >= 4) ? atoi(argv[3]) : 10;
    int64_t ts_from      = (argc >= 5) ? _strtoi64(argv[4], NULL, 10) : 0;
    int64_t ts_to        = (argc >= 6) ? _strtoi64(argv[5], NULL, 10) : 0;
    if (top_k < 1) top_k = 10;

    int has_from = (ts_from > 0);
    int has_to   = (ts_to > 0);

    /* Phase: Init */
    double t_init0 = now_sec();
    BlockMap map;
    if (block_map_init(&map, 65536) != 0) {
        fprintf(stderr, "Failed to initialize BlockMap\n");
        return 1;
    }
    char *line_buf = (char *)malloc(IO_BUF_SIZE + 1);
    if (!line_buf) {
        fprintf(stderr, "Failed to allocate IO buffer\n");
        block_map_free(&map);
        return 1;
    }
    FILE *fp = fopen(log_path, "rb");
    if (!fp) {
        perror("fopen log_file");
        free(line_buf);
        block_map_free(&map);
        return 1;
    }
    double t_init1 = now_sec();

    /* Counters */
    uint64_t total_lines = 0;
    uint64_t in_range_lines = 0;
    uint64_t matched_events = 0;
    uint64_t unknown_events = 0;
    uint64_t no_blk_lines = 0;
    uint64_t multi_distinct_blk_lines = 0;
    uint64_t multi_raw_blk_lines = 0;
    int printed_multi_samples = 0;

    double t_io = 0.0;
    double t_compute = 0.0;

    /* Streaming line-by-line scan using a 4 MB carry-over buffer */
    size_t carry = 0;
    int stop = 0;

    while (!stop) {
        double rio0 = now_sec();
        size_t nread = fread(line_buf + carry, 1, IO_BUF_SIZE - carry, fp);
        double rio1 = now_sec();
        t_io += (rio1 - rio0);

        size_t avail = carry + nread;
        if (avail == 0) break;

        double rcmp0 = now_sec();
        const char *cur = line_buf;
        const char *end = line_buf + avail;

        while (cur < end) {
            const char *nl = (const char *)memchr(cur, '\n', (size_t)(end - cur));
            if (!nl) {
                if (nread > 0) {
                    /* Incomplete trailing line: carry over to next fread */
                    break;
                }
                /* Last line at EOF without trailing '\n' */
                nl = end;
            }

            size_t len = (size_t)(nl - cur);
            if (len > 0 && cur[len - 1] == '\r') len--;

            if (len > 0) {
                total_lines++;
                int64_t ts = 0;
                int ts_ok = parse_timestamp(cur, len, &ts);

                if (ts_ok) {
                    if (has_from && ts < ts_from) {
                        cur = (nl < end) ? nl + 1 : end;
                        continue;
                    }
                    if (has_to && ts > ts_to) {
                        stop = 1;
                        break;
                    }
                }

                in_range_lines++;
                EventId ev = classify_hdfs_line(cur, len);
                if (ev == E_UNKNOWN) {
                    unknown_events++;
                } else {
                    int64_t blk_ids[8];
                    int raw_occ = 0;
                    int ndist = find_block_ids(cur, len, blk_ids, 8, &raw_occ);
                    if (ndist == 0) {
                        no_blk_lines++;
                    } else {
                        if (raw_occ >= 2) {
                            multi_raw_blk_lines++;
                        }
                        if (ndist >= 2) {
                            multi_distinct_blk_lines++;
                            if (printed_multi_samples < 5) {
                                printf("[MULTI-BLK] line #%llu (%d distinct, %d raw): %.*s\n",
                                       (unsigned long long)total_lines, ndist, raw_occ,
                                       (int)(len > 140 ? 140 : len), cur);
                                printed_multi_samples++;
                            }
                        }
                        for (int b = 0; b < ndist; ++b) {
                            if (block_map_add(&map, blk_ids[b], ev) != 0) {
                                fprintf(stderr, "Out of memory growing BlockMap\n");
                                stop = 1;
                                break;
                            }
                            matched_events++;
                        }
                    }
                }
            }

            if (nl == end) {
                cur = end;
                break;
            }
            cur = nl + 1;
        }

        carry = (size_t)(end - cur);
        if (carry > 0 && !stop) {
            memmove(line_buf, cur, carry);
        }
        double rcmp1 = now_sec();
        t_compute += (rcmp1 - rcmp0);

        if (nread == 0) break;
    }

    fclose(fp);

    /* Phase: Roll-up & Top-K */
    double t_rollup = 0.0;
    printf("\n=== PROG 1 SEQUENTIAL SUMMARY ===\n");
    printf("File                       : %s\n", log_path);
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
    printf("Distinct blk_ids           : %zu\n", map.size);
    printf("Matched (blk, event) pairs : %llu\n", (unsigned long long)matched_events);
    printf("Unknown event lines        : %llu\n", (unsigned long long)unknown_events);
    printf("Lines without blk_id       : %llu\n", (unsigned long long)no_blk_lines);
    printf("Lines w/ >=2 raw blk_      : %llu\n", (unsigned long long)multi_raw_blk_lines);
    printf("Lines w/ >=2 distinct blk_ : %llu\n", (unsigned long long)multi_distinct_blk_lines);

    print_rollup_topk(&map, top_k, &t_rollup);
    t_compute += t_rollup;

    /* Phase: Write CSV */
    double t_wr0 = now_sec();
    int wr_rc = write_block_map_csv(out_csv, &map);
    double t_wr1 = now_sec();
    double t_write = t_wr1 - t_wr0;

    double t_init = t_init1 - t_init0;
    double t_total = t_init + t_io + t_compute + t_write;

    printf("\n--- Timing Breakdown ---\n");
    printf("T_init    : %.6f s\n", t_init);
    printf("T_io      : %.6f s\n", t_io);
    printf("T_compute : %.6f s (parse/match/count + rollup/topk)\n", t_compute);
    printf("T_write   : %.6f s (%s)\n", t_write, wr_rc == 0 ? out_csv : "FAILED");
    printf("T_total   : %.6f s\n", t_total);

    free(line_buf);
    block_map_free(&map);
    return wr_rc == 0 ? 0 : 1;
}
