#include "hdfs_common.h"

#define IO_BUF_SIZE (4 * 1024 * 1024)

static void process_line(const char *cur, size_t len, int64_t base_sec, int64_t window_sec,
                         BlockMap *bmap, WinMap *wmap, uint64_t event_cnt[EVENT_COUNT],
                         uint64_t level_cnt[NUM_LEVELS], uint64_t comp_cnt[NUM_COMPS],
                         uint64_t *total_lines) {
    if (len == 0) return;
    (*total_lines)++;

    int64_t ts = 0;
    if (parse_timestamp(cur, len, &ts)) {
        int64_t diff = packed_ts_to_sec(ts) - base_sec;
        int64_t bidx = (diff >= 0) ? (diff / window_sec) : 0;
        int lvl = 0, cmp = 0;
        const char *content = NULL;
        size_t clen = 0;
        parse_line_header(cur, len, &lvl, &cmp, &content, &clen);
        level_cnt[lvl]++;
        comp_cnt[cmp]++;
        EventId ev = classify_hdfs_content(content, clen);
        event_cnt[ev]++;
        win_map_add(wmap, bidx, ev);
        if (ev != E_UNKNOWN) {
            int64_t blk_ids[8];
            int raw_occ = 0;
            int ndist = find_block_ids(cur, len, blk_ids, 8, &raw_occ);
            for (int b = 0; b < ndist; ++b) block_map_add(bmap, blk_ids[b], ev);
        }
    } else {
        int lvl = 0, cmp = 0;
        const char *content = NULL;
        size_t clen = 0;
        parse_line_header(cur, len, &lvl, &cmp, &content, &clen);
        level_cnt[lvl]++;
        comp_cnt[cmp]++;
        EventId ev = classify_hdfs_content(content, clen);
        event_cnt[ev]++;
        if (ev != E_UNKNOWN) {
            int64_t blk_ids[8];
            int raw_occ = 0;
            int ndist = find_block_ids(cur, len, blk_ids, 8, &raw_occ);
            for (int b = 0; b < ndist; ++b) block_map_add(bmap, blk_ids[b], ev);
        }
    }
}

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <log_file> [--io stream|mmap] [--k K] [--window W] [--from TS] [--to TS] [--out-dir DIR] [--write-matrix] [--bench] [--label L]\n", argv[0]);
        return 1;
    }

    const char *log_path = argv[1];
    const char *io_mode = "stream";
    const char *out_dir = NULL;
    const char *label = "dataset";
    int top_k = 10;
    int64_t window_sec = 3600;
    int64_t ts_from = 0, ts_to = 0;
    int has_from = 0, has_to = 0;
    int write_matrix = 0, bench = 0;

    for (int i = 2; i < argc; ++i) {
        if (strcmp(argv[i], "--io") == 0 && i + 1 < argc) io_mode = argv[++i];
        else if (strcmp(argv[i], "--k") == 0 && i + 1 < argc) top_k = atoi(argv[++i]);
        else if (strcmp(argv[i], "--window") == 0 && i + 1 < argc) window_sec = strtoll(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--from") == 0 && i + 1 < argc) has_from = parse_cli_ts(argv[++i], &ts_from);
        else if (strcmp(argv[i], "--to") == 0 && i + 1 < argc) has_to = parse_cli_ts(argv[++i], &ts_to);
        else if (strcmp(argv[i], "--out-dir") == 0 && i + 1 < argc) out_dir = argv[++i];
        else if (strcmp(argv[i], "--label") == 0 && i + 1 < argc) label = argv[++i];
        else if (strcmp(argv[i], "--write-matrix") == 0) write_matrix = 1;
        else if (strcmp(argv[i], "--bench") == 0) bench = 1;
    }
    if (top_k < 1) top_k = 10;
    if (window_sec < 1) window_sec = 3600;
    int use_mmap = (strcmp(io_mode, "mmap") == 0);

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

    BlockMap bmap;
    WinMap wmap;
    if (block_map_init(&bmap, 65536) != 0 || win_map_init(&wmap, 128) != 0) {
        fprintf(stderr, "Allocation failed\n");
        return 1;
    }

    uint64_t event_cnt[EVENT_COUNT] = {0};
    uint64_t level_cnt[NUM_LEVELS] = {0};
    uint64_t comp_cnt[NUM_COMPS] = {0};
    uint64_t total_lines = 0;
    double t_io = seek_ms / 1000.0;
    double t_compute = 0.0;

    if (use_mmap) {
        double m0 = now_sec();
        MappedFile mf;
        if (mmap_open(log_path, &mf) != 0) {
            perror("mmap_open");
            return 1;
        }
        t_io += now_sec() - m0;

        double c0 = now_sec();
        const char *p = mf.data + range_start;
        const char *end = mf.data + range_end;
        while (p < end) {
            const char *nl = (const char *)memchr(p, '\n', (size_t)(end - p));
            size_t len = nl ? (size_t)(nl - p) : (size_t)(end - p);
            if (len > 0 && p[len - 1] == '\r') len--;
            process_line(p, len, base_sec, window_sec, &bmap, &wmap,
                         event_cnt, level_cnt, comp_cnt, &total_lines);
            p = nl ? (nl + 1) : end;
        }
        t_compute = now_sec() - c0;
        mmap_close(&mf);
    } else {
        char *buf = (char *)malloc(IO_BUF_SIZE + 1);
        FILE *fp = fopen(log_path, "rb");
        if (!buf || !fp) {
            perror("open/alloc");
            free(buf);
            if (fp) fclose(fp);
            return 1;
        }
        file_seek64(fp, range_start, SEEK_SET);
        int64_t remaining = range_end - range_start;
        size_t carry = 0;
        while (remaining > 0 || carry > 0) {
            size_t to_read = IO_BUF_SIZE - carry;
            if ((int64_t)to_read > remaining) to_read = (size_t)remaining;
            size_t nread = 0;
            if (to_read > 0) {
                double io0 = now_sec();
                nread = fread(buf + carry, 1, to_read, fp);
                t_io += now_sec() - io0;
                remaining -= (int64_t)nread;
            }
            size_t avail = carry + nread;
            if (avail == 0) break;

            double c0 = now_sec();
            const char *cur = buf;
            const char *end = buf + avail;
            while (cur < end) {
                const char *nl = (const char *)memchr(cur, '\n', (size_t)(end - cur));
                if (!nl) {
                    if (nread > 0 && remaining > 0) break;
                    nl = end;
                }
                size_t len = (size_t)(nl - cur);
                if (len > 0 && cur[len - 1] == '\r') len--;
                process_line(cur, len, base_sec, window_sec, &bmap, &wmap,
                             event_cnt, level_cnt, comp_cnt, &total_lines);
                cur = (nl < end) ? (nl + 1) : end;
            }
            carry = (size_t)(end - cur);
            if (carry > 0) memmove(buf, cur, carry);
            t_compute += now_sec() - c0;
            if (nread == 0 && remaining > 0) break;
        }
        fclose(fp);
        free(buf);
    }

    double k0 = now_sec();
    BlockStat *bstats = NULL;
    size_t nblocks = 0;
    EventStat estats[NUM_EVENTS];
    WinEntry *wins = NULL;
    size_t nwins = 0;
    compute_rollup(&bmap, 1, &wmap, bmap.size, &bstats, &nblocks, estats, &wins, &nwins);
    double t_topk_ms = (now_sec() - k0) * 1000.0;
    double t_total_ms = (now_sec() - t_all0) * 1000.0;

    if (out_dir) {
        AnalysisSummary sum;
        memset(&sum, 0, sizeof(sum));
        memcpy(sum.event_cnt, event_cnt, sizeof(event_cnt));
        memcpy(sum.level_cnt, level_cnt, sizeof(level_cnt));
        memcpy(sum.comp_cnt, comp_cnt, sizeof(comp_cnt));
        sum.total_lines = total_lines;
        sum.unique_blocks = bmap.size;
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
        if (write_all_csvs(out_dir, &sum, bstats, nblocks, estats, wins, nwins, &bmap, 1, write_matrix) != 0) {
            fprintf(stderr, "Failed writing outputs to %s\n", out_dir);
            return 1;
        }
    }

    if (bench) {
        printf("%s,sequential,%s,1,%lld,%llu,%zu,%.3f,%.3f,0.000,%.3f,%.3f\n",
               label, io_mode, (long long)(range_end - range_start),
               (unsigned long long)total_lines, bmap.size,
               t_io * 1000.0, t_compute * 1000.0, t_topk_ms, t_total_ms);
    } else {
        printf("Mode: sequential | IO: %s | Bytes: %lld | Lines: %llu | Blocks: %zu | Windows: %zu\n",
               io_mode, (long long)(range_end - range_start),
               (unsigned long long)total_lines, bmap.size, nwins);
        printf("Time(ms): io=%.3f compute=%.3f merge=0.000 topk=%.3f total=%.3f\n",
               t_io * 1000.0, t_compute * 1000.0, t_topk_ms, t_total_ms);
        printf("DONE\n");
    }

    free(bstats);
    free(wins);
    win_map_free(&wmap);
    block_map_free(&bmap);
    return 0;
}
