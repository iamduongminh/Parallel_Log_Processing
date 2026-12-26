#include "hdfs_common.h"
#include <omp.h>

/*
 * Program 1 (Approach 1 - Bounded Local Map + Progressive Flush to Sharded Global Table):
 *   - Each OpenMP thread keeps a FIXED-size local BlockMap (never grows).
 *   - When local_map hits ~70% load factor, the thread flushes its entries
 *     into P global shards (shard = hash(blk_id) & (P - 1)), batching entries
 *     per shard so each shard lock is acquired at most once per flush.
 *   - At thread exit, any remaining local entries are flushed.
 *   - Final rollup, Top-K, and CSV output read directly across shards[0..P-1]
 *     (no final serial merge into one giant map!).
 *
 * Usage:
 *   prog1_omp_shard <log_file> [threads] [out_csv] [top_k] [local_cap] [num_shards]
 */

#define CHUNK_SIZE      (4 * 1024 * 1024) /* 4 MB read chunk */
#define LINE_TAIL_GUARD 4096

typedef struct {
    BlockMap   map;
    omp_lock_t lock;
} Shard;

static inline size_t round_up_pow2(size_t x, size_t min_val) {
    size_t p = min_val;
    while (p < x) p <<= 1;
    return p;
}

static inline void block_map_clear(BlockMap *m) {
    memset(m->entries, 0, m->capacity * sizeof(BlockEntry));
    m->size = 0;
}

/*
 * Insert into a BOUNDED local BlockMap.
 * Returns 1 if inserted/updated, 0 if map is full (caller must flush first).
 */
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
    if ((m->size + 1) * 10 >= m->capacity * 7) {
        return 0; /* Full: trigger flush */
    }
    m->entries[idx].used = 1;
    m->entries[idx].blk_id = blk_id;
    m->entries[idx].counts[ev - 1] = 1;
    m->size++;
    return 1;
}

/*
 * Flush all used entries in `lm` into `shards[0..num_shards-1]`.
 * Uses counting-sort bucketing by shard so each shard lock is acquired
 * at most once per flush, and never holds more than one lock at a time.
 */
static int flush_local_to_shards(BlockMap *lm, Shard *shards, int num_shards,
                                 int *shard_counts, int *shard_offsets,
                                 int *shard_cursor, size_t *packed_indices,
                                 double *out_lock_wait_sec,
                                 uint64_t *out_flushed_entries) {
    if (lm->size == 0) return 0;

    int mask = num_shards - 1;
    memset(shard_counts, 0, (size_t)num_shards * sizeof(int));

    for (size_t i = 0; i < lm->capacity; ++i) {
        if (!lm->entries[i].used) continue;
        int s = (int)(hash_i64(lm->entries[i].blk_id) & (uint64_t)mask);
        shard_counts[s]++;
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
        double w1 = now_sec();
        wait_acc += (w1 - w0);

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

    if (out_lock_wait_sec) *out_lock_wait_sec += wait_acc;
    if (out_flushed_entries) *out_flushed_entries += (uint64_t)lm->size;
    block_map_clear(lm);
    return 0;
}

static int write_shards_csv(const char *path, const Shard *shards, int num_shards) {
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

    for (int s = 0; s < num_shards; ++s) {
        const BlockMap *m = &shards[s].map;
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
    }

    fclose(fp);
    return 0;
}

static void print_shards_rollup_topk(const Shard *shards, int num_shards, int top_k,
                                     size_t total_distinct, double *out_rollup_sec) {
    double t0 = now_sec();

    uint64_t col_totals[NUM_EVENTS] = {0};
    BlockStat *bstats = NULL;
    if (total_distinct > 0) {
        bstats = (BlockStat *)malloc(total_distinct * sizeof(BlockStat));
    }

    size_t bi = 0;
    for (int s = 0; s < num_shards; ++s) {
        const BlockMap *m = &shards[s].map;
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

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr,
                "Usage: %s <log_file> [threads] [out_csv] [top_k] [local_cap] [num_shards]\n",
                argv[0]);
        return 1;
    }

    const char *log_path = argv[1];
    int num_threads      = (argc >= 3) ? atoi(argv[2]) : omp_get_max_threads();
    const char *out_csv  = (argc >= 4) ? argv[3] : "prog1_omp_shard_out.csv";
    int top_k            = (argc >= 5) ? atoi(argv[4]) : 10;
    size_t local_cap     = (argc >= 6) ? (size_t)strtoull(argv[5], NULL, 10) : 16384;
    int num_shards       = (argc >= 7) ? atoi(argv[6]) : 64;

    if (num_threads < 1) num_threads = 1;
    if (top_k < 1) top_k = 10;
    local_cap = round_up_pow2(local_cap, 256);
    num_shards = (int)round_up_pow2((size_t)(num_shards < 1 ? 1 : num_shards), 1);

    double t_init0 = now_sec();
    FILE *probe = fopen(log_path, "rb");
    if (!probe) {
        perror("fopen log_file");
        return 1;
    }
    file_seek64(probe, 0, SEEK_END);
    int64_t file_size = file_tell64(probe);
    fclose(probe);

    Shard *shards = (Shard *)calloc((size_t)num_shards, sizeof(Shard));
    if (!shards) {
        fprintf(stderr, "Failed to allocate shards\n");
        return 1;
    }
    size_t init_shard_cap = 1024;
    for (int s = 0; s < num_shards; ++s) {
        if (block_map_init(&shards[s].map, init_shard_cap) != 0) {
            fprintf(stderr, "Failed to init shard %d\n", s);
            return 1;
        }
        omp_init_lock(&shards[s].lock);
    }

    int64_t next_offset = 0;
    uint64_t total_lines = 0;
    uint64_t matched_events = 0;
    uint64_t unknown_events = 0;
    uint64_t no_blk_lines = 0;
    uint64_t total_flushes = 0;
    uint64_t total_flushed_entries = 0;
    uint64_t chunks_processed = 0;
    int fatal_error = 0;

    double max_thread_io = 0.0;
    double max_thread_compute = 0.0;
    double max_thread_flush = 0.0;
    double max_thread_lock_wait = 0.0;
    double sum_thread_flush = 0.0;
    double sum_thread_lock_wait = 0.0;

    double t_init1 = now_sec();
    double t_par0 = now_sec();

    #pragma omp parallel num_threads(num_threads)
    {
        BlockMap lm;
        int ok = (block_map_init(&lm, local_cap) == 0);
        char *buf = (char *)malloc(1 + CHUNK_SIZE + LINE_TAIL_GUARD + 1);
        int *shard_counts = (int *)malloc((size_t)num_shards * sizeof(int));
        int *shard_offsets = (int *)malloc((size_t)num_shards * sizeof(int));
        int *shard_cursor = (int *)malloc((size_t)num_shards * sizeof(int));
        size_t *packed_indices = (size_t *)malloc(local_cap * sizeof(size_t));
        FILE *fp = fopen(log_path, "rb");

        uint64_t l_total = 0;
        uint64_t l_matched = 0;
        uint64_t l_unknown = 0;
        uint64_t l_no_blk = 0;
        uint64_t l_flushes = 0;
        uint64_t l_flushed_entries = 0;
        uint64_t l_chunks = 0;
        double l_io = 0.0;
        double l_cmp = 0.0;
        double l_flush = 0.0;
        double l_lock_wait = 0.0;

        if (!ok || !buf || !shard_counts || !shard_offsets || !shard_cursor || !packed_indices || !fp) {
            #pragma omp atomic write
            fatal_error = 1;
        } else {
            while (1) {
                int64_t my_start = 0;
                int64_t my_end = 0;
                int done = 0;

                #pragma omp critical(chunk_alloc)
                {
                    if (fatal_error || next_offset >= file_size) {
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

                while (pos < chunk_span && pos < got) {
                    const char *cur = buf + pos;
                    const char *nl = (const char *)memchr(cur, '\n', got - pos);
                    size_t len = nl ? (size_t)(nl - cur) : (got - pos);
                    size_t next_pos = nl ? (pos + len + 1) : got;

                    if (len > 0 && cur[len - 1] == '\r') len--;

                    if (len > 0) {
                        l_total++;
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
                                for (int b = 0; b < ndist; ++b) {
                                    if (!block_map_add_bounded(&lm, blk_ids[b], ev)) {
                                        double f0 = now_sec();
                                        if (flush_local_to_shards(&lm, shards, num_shards,
                                                                  shard_counts, shard_offsets,
                                                                  shard_cursor, packed_indices,
                                                                  &l_lock_wait,
                                                                  &l_flushed_entries) != 0) {
                                            #pragma omp atomic write
                                            fatal_error = 1;
                                            break;
                                        }
                                        double f1 = now_sec();
                                        l_flush += (f1 - f0);
                                        l_flushes++;
                                        block_map_add_bounded(&lm, blk_ids[b], ev);
                                    }
                                    l_matched++;
                                }
                                if (fatal_error) break;
                            }
                        }
                    }

                    pos = next_pos;
                }
                double cmp1 = now_sec();
                l_cmp += (cmp1 - cmp0);
            }

            /* Final flush of remaining local entries */
            if (!fatal_error && lm.size > 0) {
                double f0 = now_sec();
                if (flush_local_to_shards(&lm, shards, num_shards,
                                          shard_counts, shard_offsets,
                                          shard_cursor, packed_indices,
                                          &l_lock_wait,
                                          &l_flushed_entries) != 0) {
                    #pragma omp atomic write
                    fatal_error = 1;
                }
                double f1 = now_sec();
                l_flush += (f1 - f0);
                l_flushes++;
            }
        }

        if (fp) fclose(fp);
        free(packed_indices);
        free(shard_cursor);
        free(shard_offsets);
        free(shard_counts);
        free(buf);
        if (ok) block_map_free(&lm);

        #pragma omp critical(stats_merge)
        {
            total_lines += l_total;
            matched_events += l_matched;
            unknown_events += l_unknown;
            no_blk_lines += l_no_blk;
            total_flushes += l_flushes;
            total_flushed_entries += l_flushed_entries;
            chunks_processed += l_chunks;
            sum_thread_flush += l_flush;
            sum_thread_lock_wait += l_lock_wait;
            if (l_io > max_thread_io) max_thread_io = l_io;
            if (l_cmp > max_thread_compute) max_thread_compute = l_cmp;
            if (l_flush > max_thread_flush) max_thread_flush = l_flush;
            if (l_lock_wait > max_thread_lock_wait) max_thread_lock_wait = l_lock_wait;
        }
    }

    double t_par1 = now_sec();

    if (fatal_error) {
        fprintf(stderr, "Fatal error during processing (OOM or file error)\n");
        return 1;
    }

    size_t total_distinct = 0;
    size_t global_cap_slots = 0;
    for (int s = 0; s < num_shards; ++s) {
        total_distinct += shards[s].map.size;
        global_cap_slots += shards[s].map.capacity;
    }

    double global_ram_mb = (double)(global_cap_slots * sizeof(BlockEntry)) / (1024.0 * 1024.0);
    double local_ram_mb  = (double)((size_t)num_threads * local_cap * sizeof(BlockEntry)) / (1024.0 * 1024.0);

    double t_rollup = 0.0;
    printf("\n=== PROG 1 SHARDED (Approach 1: Bounded Local + Progressive Flush) ===\n");
    printf("File                       : %s\n", log_path);
    printf("Threads                    : %d\n", num_threads);
    printf("Local map cap (per thread) : %zu slots (%.2f MB/thread, %.2f MB total)\n",
           local_cap,
           (double)(local_cap * sizeof(BlockEntry)) / (1024.0 * 1024.0),
           local_ram_mb);
    printf("Shards                     : %d (global cap %zu slots, %.2f MB)\n",
           num_shards, global_cap_slots, global_ram_mb);
    printf("Total lines scanned        : %llu\n", (unsigned long long)total_lines);
    printf("Chunks processed (4 MB)    : %llu\n", (unsigned long long)chunks_processed);
    printf("Distinct blk_ids           : %zu\n", total_distinct);
    printf("Matched (blk, event) pairs : %llu\n", (unsigned long long)matched_events);
    printf("Unknown event lines        : %llu\n", (unsigned long long)unknown_events);
    printf("Lines without blk_id       : %llu\n", (unsigned long long)no_blk_lines);
    printf("Total flushes              : %llu\n", (unsigned long long)total_flushes);
    printf("Total flushed entries      : %llu\n", (unsigned long long)total_flushed_entries);
    printf("Est. map RAM (local+global): %.2f MB\n", local_ram_mb + global_ram_mb);

    print_shards_rollup_topk(shards, num_shards, top_k, total_distinct, &t_rollup);

    double t_wr0 = now_sec();
    int wr_rc = write_shards_csv(out_csv, shards, num_shards);
    double t_wr1 = now_sec();

    double t_init = t_init1 - t_init0;
    double t_par = t_par1 - t_par0;
    double t_write = t_wr1 - t_wr0;
    double t_total = t_init + t_par + t_rollup + t_write;

    printf("\n--- Timing Breakdown ---\n");
    printf("T_init        : %.6f s\n", t_init);
    printf("T_parallel    : %.6f s (max IO=%.6f s, max compute=%.6f s, max flush=%.6f s, max lock_wait=%.6f s)\n",
           t_par, max_thread_io, max_thread_compute, max_thread_flush, max_thread_lock_wait);
    printf("Avg flush/thr : %.6f s (avg lock_wait/thr=%.6f s)\n",
           sum_thread_flush / num_threads, sum_thread_lock_wait / num_threads);
    printf("T_rollup_topk : %.6f s\n", t_rollup);
    printf("T_write       : %.6f s (%s)\n", t_write, wr_rc == 0 ? out_csv : "FAILED");
    printf("T_total       : %.6f s\n", t_total);

    for (int s = 0; s < num_shards; ++s) {
        omp_destroy_lock(&shards[s].lock);
        block_map_free(&shards[s].map);
    }
    free(shards);
    return wr_rc == 0 ? 0 : 1;
}
