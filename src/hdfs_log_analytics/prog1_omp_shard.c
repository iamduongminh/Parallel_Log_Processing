#include "hdfs_common.h"
#include <omp.h>

typedef struct {
    BlockMap   map;
    omp_lock_t lock;
} Shard;

static inline size_t round_up_pow2(size_t x, size_t min_val) {
    size_t p = min_val;
    while (p < x) p <<= 1;
    return p;
}

/* Returns 0 when load factor reaches 70% so caller flushes to global shards. */
static inline int block_map_add_bounded(BlockMap *m, int64_t blk_id, EventId ev) {
    if (ev < E1 || ev > E29) return 1;
    size_t mask = m->capacity - 1;
    size_t idx = (size_t)hash_i64(blk_id) & mask;
    while (m->entries[idx].used) {
        if (m->entries[idx].blk_id == blk_id) {
            m->entries[idx].counts[ev - 1]++;
            return 1;
        }
        idx = (idx + 1) & mask;
    }
    if ((m->size + 1) * 10 >= m->capacity * 7) return 0;
    m->entries[idx].used = 1;
    m->entries[idx].blk_id = blk_id;
    m->entries[idx].counts[ev - 1] = 1;
    m->size++;
    return 1;
}

static int flush_local_to_shards(BlockMap *lm, Shard *shards, int num_shards,
                                 int *shard_counts, int *shard_offsets,
                                 int *shard_cursor, size_t *packed_indices,
                                 double *lock_wait_acc, uint64_t *flushed_entries) {
    if (lm->size == 0) return 0;
    int mask = num_shards - 1;
    memset(shard_counts, 0, (size_t)num_shards * sizeof(int));

    for (size_t i = 0; i < lm->capacity; ++i) {
        if (!lm->entries[i].used) continue;
        shard_counts[(int)(hash_i64(lm->entries[i].blk_id) & (uint64_t)mask)]++;
    }
    int running = 0;
    for (int s = 0; s < num_shards; ++s) {
        shard_offsets[s] = running;
        shard_cursor[s] = running;
        running += shard_counts[s];
    }
    for (size_t i = 0; i < lm->capacity; ++i) {
        if (!lm->entries[i].used) continue;
        int s = (int)(hash_i64(lm->entries[i].blk_id) & (uint64_t)mask);
        packed_indices[shard_cursor[s]++] = i;
    }

    double wait_acc = 0.0;
    for (int s = 0; s < num_shards; ++s) {
        int cnt = shard_counts[s];
        if (cnt == 0) continue;
        int begin = shard_offsets[s];
        int end = begin + cnt;
        double w0 = now_sec();
        omp_set_lock(&shards[s].lock);
        wait_acc += now_sec() - w0;
        int rc = 0;
        for (int p = begin; p < end; ++p) {
            if (block_map_add_entry(&shards[s].map, &lm->entries[packed_indices[p]]) != 0) {
                rc = -1;
                break;
            }
        }
        omp_unset_lock(&shards[s].lock);
        if (rc != 0) return -1;
    }

    *lock_wait_acc += wait_acc;
    *flushed_entries += (uint64_t)lm->size;
    block_map_clear(lm);
    return 0;
}

typedef struct {
    BlockMap *lm;
    Shard *shards;
    int num_shards;
    int *shard_counts;
    int *shard_offsets;
    int *shard_cursor;
    size_t *packed_indices;
    double *flush_acc;
    double *lock_wait_acc;
    uint64_t *flushes;
    uint64_t *flushed_entries;
    WinMap *wm;
    uint64_t *evc;
    uint64_t *lvlc;
    uint64_t *cmpc;
    uint64_t *lines;
    int64_t base_sec;
    int64_t window_sec;
    int error;
} ShardCtx;

static void shard_process_line(ShardCtx *ctx, const char *cur, size_t len) {
    if (len == 0) return;
    (*ctx->lines)++;

    int64_t ts = 0;
    int has_ts = parse_timestamp(cur, len, &ts);
    int lvl = 0, cmp = 0;
    const char *content = NULL;
    size_t clen = 0;
    parse_line_header(cur, len, &lvl, &cmp, &content, &clen);
    ctx->lvlc[lvl]++;
    ctx->cmpc[cmp]++;
    EventId ev = classify_hdfs_content(content, clen);
    ctx->evc[ev]++;
    if (has_ts) {
        int64_t diff = packed_ts_to_sec(ts) - ctx->base_sec;
        int64_t bidx = (diff >= 0) ? (diff / ctx->window_sec) : 0;
        win_map_add(ctx->wm, bidx, ev);
    }
    if (ev != E_UNKNOWN) {
        int64_t blk_ids[8];
        int raw_occ = 0;
        int ndist = find_block_ids(cur, len, blk_ids, 8, &raw_occ);
        for (int b = 0; b < ndist; ++b) {
            if (!block_map_add_bounded(ctx->lm, blk_ids[b], ev)) {
                double f0 = now_sec();
                if (flush_local_to_shards(ctx->lm, ctx->shards, ctx->num_shards,
                                          ctx->shard_counts, ctx->shard_offsets,
                                          ctx->shard_cursor, ctx->packed_indices,
                                          ctx->lock_wait_acc, ctx->flushed_entries) != 0) {
                    ctx->error = 1;
                    return;
                }
                *ctx->flush_acc += now_sec() - f0;
                (*ctx->flushes)++;
                block_map_add_bounded(ctx->lm, blk_ids[b], ev);
            }
        }
    }
}

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <log_file> [--threads T] [--io stream|mmap] [--chunk-mb M] [--local-cap C] [--shards P] [--k K] [--window W] [--from TS] [--to TS] [--out-dir DIR] [--write-matrix] [--bench] [--label L]\n", argv[0]);
        return 1;
    }

    const char *log_path = argv[1];
    const char *io_mode = "stream";
    const char *out_dir = NULL;
    const char *label = "dataset";
    int num_threads = omp_get_max_threads();
    int chunk_mb = DEFAULT_CHUNK_MB;
    size_t local_cap = 16384;
    int num_shards = 64;
    int top_k = 10;
    int64_t window_sec = 3600;
    int64_t ts_from = 0, ts_to = 0;
    int has_from = 0, has_to = 0;
    int write_matrix = 0, bench = 0;

    for (int i = 2; i < argc; ++i) {
        if (strcmp(argv[i], "--threads") == 0 && i + 1 < argc) num_threads = atoi(argv[++i]);
        else if (strcmp(argv[i], "--io") == 0 && i + 1 < argc) io_mode = argv[++i];
        else if (strcmp(argv[i], "--chunk-mb") == 0 && i + 1 < argc) chunk_mb = atoi(argv[++i]);
        else if (strcmp(argv[i], "--local-cap") == 0 && i + 1 < argc) local_cap = (size_t)strtoull(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--shards") == 0 && i + 1 < argc) num_shards = atoi(argv[++i]);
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
    local_cap = round_up_pow2(local_cap, 256);
    num_shards = (int)round_up_pow2((size_t)(num_shards < 1 ? 1 : num_shards), 1);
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

    int64_t range_bytes = range_end - range_start;
    int64_t chunk_bytes = (int64_t)chunk_mb * 1024LL * 1024LL;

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

    Shard *shards = (Shard *)calloc((size_t)num_shards, sizeof(Shard));
    WinMap *local_wmaps = (WinMap *)calloc((size_t)num_threads, sizeof(WinMap));
    uint64_t (*local_ev)[EVENT_COUNT] = calloc((size_t)num_threads, sizeof(*local_ev));
    uint64_t (*local_lvl)[NUM_LEVELS] = calloc((size_t)num_threads, sizeof(*local_lvl));
    uint64_t (*local_cmp)[NUM_COMPS] = calloc((size_t)num_threads, sizeof(*local_cmp));
    uint64_t *local_lines = (uint64_t *)calloc((size_t)num_threads, sizeof(uint64_t));
    double *local_io = (double *)calloc((size_t)num_threads, sizeof(double));
    if (!shards || !local_wmaps || !local_ev || !local_lvl || !local_cmp || !local_lines || !local_io) {
        fprintf(stderr, "Allocation failed\n");
        return 1;
    }
    for (int s = 0; s < num_shards; ++s) {
        if (block_map_init(&shards[s].map, 1024) != 0) return 1;
        omp_init_lock(&shards[s].lock);
    }
    for (int t = 0; t < num_threads; ++t) {
        if (win_map_init(&local_wmaps[t], 64) != 0) return 1;
    }

    uint64_t total_flushes = 0, total_flushed_entries = 0;
    double max_flush = 0.0, max_lock_wait = 0.0;
    int fatal_error = 0;

    double t_par0 = now_sec();
    #pragma omp parallel num_threads(num_threads)
    {
        int tid = omp_get_thread_num();
        BlockMap lm;
        int ok = (block_map_init(&lm, local_cap) == 0);
        int *scnt = (int *)malloc((size_t)num_shards * sizeof(int));
        int *soff = (int *)malloc((size_t)num_shards * sizeof(int));
        int *scur = (int *)malloc((size_t)num_shards * sizeof(int));
        size_t *pidx = (size_t *)malloc(local_cap * sizeof(size_t));
        char *buf = use_mmap ? NULL : (char *)malloc(1 + (size_t)chunk_bytes + LINE_TAIL_GUARD + 1);
        FILE *fp = use_mmap ? NULL : fopen(log_path, "rb");

        double l_flush = 0.0, l_wait = 0.0;
        uint64_t l_flushes = 0, l_flushed = 0;

        if (!ok || !scnt || !soff || !scur || !pidx || (!use_mmap && (!buf || !fp))) {
            #pragma omp atomic write
            fatal_error = 1;
        } else {
            ShardCtx ctx = {
                &lm, shards, num_shards, scnt, soff, scur, pidx,
                &l_flush, &l_wait, &l_flushes, &l_flushed,
                &local_wmaps[tid], local_ev[tid], local_lvl[tid], local_cmp[tid],
                &local_lines[tid], base_sec, window_sec, 0
            };

            int64_t s = range_start + (range_bytes * tid) / num_threads;
            int64_t e = range_start + (range_bytes * (tid + 1)) / num_threads;
            if (use_mmap) {
                if (s < e) {
                    int64_t pos = s;
                    if (s > range_start && mf.data[s - 1] != '\n') {
                        const char *nl = (const char *)memchr(mf.data + s, '\n', (size_t)(range_end - s));
                        pos = nl ? ((int64_t)(nl - mf.data) + 1) : e;
                    }
                    while (pos < e && !ctx.error) {
                        const char *cur = mf.data + pos;
                        const char *nl = (const char *)memchr(cur, '\n', (size_t)(range_end - pos));
                        size_t len = nl ? (size_t)(nl - cur) : (size_t)(range_end - pos);
                        int64_t next_pos = nl ? (pos + (int64_t)len + 1) : range_end;
                        if (len > 0 && cur[len - 1] == '\r') len--;
                        shard_process_line(&ctx, cur, len);
                        pos = next_pos;
                    }
                }
            } else {
                for (int64_t cs = s; cs < e && !ctx.error; cs += chunk_bytes) {
                    int64_t ce = cs + chunk_bytes;
                    if (ce > e) ce = e;
                    int64_t lead = (cs > range_start) ? 1 : 0;
                    int64_t read_off = cs - lead;
                    int64_t read_len = lead + (ce - cs) + LINE_TAIL_GUARD;
                    if (read_off + read_len > range_end) read_len = range_end - read_off;

                    double io0 = now_sec();
                    file_seek64(fp, read_off, SEEK_SET);
                    size_t got = fread(buf, 1, (size_t)read_len, fp);
                    local_io[tid] += now_sec() - io0;
                    if (got == 0) continue;

                    size_t chunk_span = (size_t)lead + (size_t)(ce - cs);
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
                    while (pos < chunk_span && pos < got && !ctx.error) {
                        const char *cur = buf + pos;
                        const char *nl = (const char *)memchr(cur, '\n', got - pos);
                        size_t len = nl ? (size_t)(nl - cur) : (got - pos);
                        size_t next_pos = nl ? (pos + len + 1) : got;
                        if (len > 0 && cur[len - 1] == '\r') len--;
                        shard_process_line(&ctx, cur, len);
                        pos = next_pos;
                    }
                }
            }

            if (!ctx.error && lm.size > 0) {
                double f0 = now_sec();
                if (flush_local_to_shards(&lm, shards, num_shards, scnt, soff, scur, pidx, &l_wait, &l_flushed) != 0) {
                    ctx.error = 1;
                }
                l_flush += now_sec() - f0;
                l_flushes++;
            }
            if (ctx.error) {
                #pragma omp atomic write
                fatal_error = 1;
            }
        }

        if (fp) fclose(fp);
        free(buf);
        free(pidx);
        free(scur);
        free(soff);
        free(scnt);
        if (ok) block_map_free(&lm);

        #pragma omp critical(shard_stats)
        {
            total_flushes += l_flushes;
            total_flushed_entries += l_flushed;
            if (l_flush > max_flush) max_flush = l_flush;
            if (l_wait > max_lock_wait) max_lock_wait = l_wait;
        }
    }
    double t_par = now_sec() - t_par0;
    if (use_mmap) mmap_close(&mf);
    if (fatal_error) {
        fprintf(stderr, "Shard execution failed\n");
        return 1;
    }

    double t_m0 = now_sec();
    WinMap global_wmap;
    if (win_map_init(&global_wmap, 128) != 0) return 1;
    uint64_t event_cnt[EVENT_COUNT] = {0};
    uint64_t level_cnt[NUM_LEVELS] = {0};
    uint64_t comp_cnt[NUM_COMPS] = {0};
    uint64_t total_lines = 0;
    double max_io = 0.0;

    for (int t = 0; t < num_threads; ++t) {
        win_map_merge(&global_wmap, &local_wmaps[t]);
        for (int e = 0; e < EVENT_COUNT; ++e) event_cnt[e] += local_ev[t][e];
        for (int i = 0; i < NUM_LEVELS; ++i) level_cnt[i] += local_lvl[t][i];
        for (int i = 0; i < NUM_COMPS; ++i) comp_cnt[i] += local_cmp[t][i];
        total_lines += local_lines[t];
        if (local_io[t] > max_io) max_io = local_io[t];
        win_map_free(&local_wmaps[t]);
    }
    free(local_wmaps);
    free(local_ev);
    free(local_lvl);
    free(local_cmp);
    free(local_lines);
    free(local_io);
    double t_merge_ms = (now_sec() - t_m0) * 1000.0;

    double t_k0 = now_sec();
    BlockMap *shard_maps = (BlockMap *)malloc((size_t)num_shards * sizeof(BlockMap));
    size_t total_distinct = 0;
    for (int s = 0; s < num_shards; ++s) {
        shard_maps[s] = shards[s].map;
        total_distinct += shards[s].map.size;
    }
    BlockStat *bstats = NULL;
    size_t nblocks = 0;
    EventStat estats[NUM_EVENTS];
    WinEntry *wins = NULL;
    size_t nwins = 0;
    compute_rollup(shard_maps, num_shards, &global_wmap, total_distinct, &bstats, &nblocks, estats, &wins, &nwins);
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
        sum.unique_blocks = total_distinct;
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
        if (write_all_csvs(out_dir, &sum, bstats, nblocks, estats, wins, nwins, shard_maps, num_shards, write_matrix) != 0) {
            fprintf(stderr, "Failed writing outputs to %s\n", out_dir);
            return 1;
        }
    }

    if (bench) {
        printf("%s,sharded,%s,%d,%lld,%llu,%zu,%.3f,%.3f,%.3f,%.3f,%.3f\n",
               label, io_mode, num_threads, (long long)range_bytes,
               (unsigned long long)total_lines, total_distinct,
               t_io_ms, t_comp_ms, t_merge_ms, t_topk_ms, t_total_ms);
    } else {
        printf("Mode: sharded | IO: %s | Threads: %d | Shards: %d | LocalCap: %zu | Flushes: %llu (%llu entries, %.1f ms max, %.1f ms lock)\n",
               io_mode, num_threads, num_shards, local_cap,
               (unsigned long long)total_flushes, (unsigned long long)total_flushed_entries,
               max_flush * 1000.0, max_lock_wait * 1000.0);
        printf("Bytes: %lld | Lines: %llu | Blocks: %zu | Windows: %zu\n",
               (long long)range_bytes, (unsigned long long)total_lines, total_distinct, nwins);
        printf("Time(ms): io=%.3f compute=%.3f merge=%.3f topk=%.3f total=%.3f\n",
               t_io_ms, t_comp_ms, t_merge_ms, t_topk_ms, t_total_ms);
        printf("DONE\n");
    }

    free(shard_maps);
    free(bstats);
    free(wins);
    win_map_free(&global_wmap);
    for (int s = 0; s < num_shards; ++s) {
        omp_destroy_lock(&shards[s].lock);
        block_map_free(&shards[s].map);
    }
    free(shards);
    return 0;
}
