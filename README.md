# Parallel Log Processing (MI4364 — Tính toán song song)

Đồ án học phần **Tính toán song song (MI4364)**, Khoa Toán - Tin, Đại học Bách khoa Hà Nội (Học kỳ 2026.1).

- **Chủ đề:** Phân tích và thống kê log hệ thống HDFS bằng OpenMP (Chủ đề 13) kèm bài thực hành chung A1 (Tích vô hướng hai vector).
- **Giảng viên hướng dẫn:** TS. Vũ Thành Nam
- **Nhóm thực hiện (Toán Tin 01 — K68):**
  - Dương Quang Minh — `20237362`
  - Nguyễn Anh Văn — `20237404`
  - Nguyễn Văn Việt — `20237407`

## Cấu trúc thư mục

```text
Parallel_Log_Processing/
├── src/
│   ├── dot_product/
│   │   └── dot_product.c              # Bài A1 (6 chế độ OpenMP)
│   └── hdfs_log_analytics/
│       ├── hdfs_common.h              # Parser HDFS, BlockMap phẳng, WinMap, mmap, Binary Search
│       ├── prog1_seq.c                # Tuần tự (stream / mmap)
│       ├── prog1_omp.c                # Song song OpenMP (static / dynamic / guided, stream / mmap)
│       ├── prog1_omp_shard.c          # Song song bản giới hạn local map + xả theo lô vào global shards
│       └── prog2_timewindow.c         # Thống kê độc lập theo cửa sổ thời gian
├── tests/
│   └── test_verify_all.py             # Kiểm chứng tự động A1, A2, Binary Search và Oracle 575.061 × 29
├── scripts/
│   ├── prepare_benchmark_data.py      # Cắt tập 10% và 50% từ HDFS.log
│   ├── run_benchmarks.py              # Chạy benchmark tự động (5 lần lặp + 1 lượt warm-up)
│   └── plot_results.py                # Tổng hợp median/IQR/speedup/efficiency và vẽ biểu đồ PNG
├── outputs/
│   ├── raw/                           # env_info.json, bench_a1.csv, bench_a2.csv
│   ├── statistics/                    # summary_*.csv, chunk_sensitivity.csv, query_bench.csv, full_result/, query_3h_result/
│   └── figures/                       # Biểu đồ 300 DPI
├── data/
│   ├── sample/HDFS_sample.log         # Mẫu 2.000 dòng
│   ├── benchmark/                     # Sinh bằng prep-data (ignored)
│   └── dataset/HDFS_v1/               # Dữ liệu gốc 1,47 GiB & Oracle (ignored)
├── Makefile
├── CONTRIBUTIONS.md
└── AI_USAGE.md
```

## Biên dịch

Yêu cầu: GCC hỗ trợ C11 và OpenMP (trên Windows dùng WinLibs GCC + `mingw32-make`), Python 3 với `numpy`, `pandas`, `matplotlib`.

```bash
mingw32-make          # Biên dịch cả 5 chương trình vào build/
mingw32-make clean    # Xóa thư mục build/
```

## Cách chạy nhanh

### Bài A1 — Tích vô hướng hai vector

```bash
build\dot_product.exe 5000000 6
build\dot_product.exe --bench 100000000 6 5
```

### Bài A2 — Phân tích log HDFS (`11.175.629` dòng, `1,47 GiB`)

```bash
# Tuần tự
build\prog1_seq.exe data\dataset\HDFS_v1\HDFS.log --io stream --k 10 --window 3600 --out-dir out_seq

# Song song OpenMP (chọn static | dynamic | guided, stream | mmap, --chunk-mb)
build\prog1_omp.exe data\dataset\HDFS_v1\HDFS.log --threads 12 --method static --io stream --chunk-mb 4 --out-dir out_omp

# Song song Sharded (giới hạn local map, xả theo lô vào P global shards)
build\prog1_omp_shard.exe data\dataset\HDFS_v1\HDFS.log --threads 12 --io stream --local-cap 16384 --shards 64 --out-dir out_shard

# Truy vấn khoảng thời gian [from, to] bằng Binary Search trên đĩa
build\prog1_omp.exe data\dataset\HDFS_v1\HDFS.log --threads 6 --from "081109 210000" --to "081110 000000" --out-dir out_3h

# Chương trình thống kê cửa sổ thời gian độc lập
build\prog2_timewindow.exe data\dataset\HDFS_v1\HDFS.log 3600 10 6 prog2_windows.csv
```

## Kiểm chứng & Benchmark

```bash
mingw32-make test         # Kiểm chứng nhanh trên HDFS_sample.log
mingw32-make test-full    # Kiểm chứng toàn bộ 1,47 GiB + đối chiếu Oracle 575.061 × 29 ô
mingw32-make prep-data    # Tạo HDFS_10pct.log và HDFS_50pct.log
mingw32-make bench        # Chạy đầy đủ benchmark (5 lần lặp)
mingw32-make plot         # Xuất bảng thống kê và biểu đồ PNG
```

## Kết quả thực nghiệm nổi bật (`HDFS.log` 100%, 5 lần lặp median)

- **Môi trường:** AMD Ryzen 5 5600H (12 luồng logic), RAM 14,9 GB, Windows 11, GCC 16.2.0 (`-O2 -std=gnu11 -fopenmp`).
- **Độ chính xác:** Khớp tuyệt đối **575.061 × 29 = 16.676.769** ô với `Event_occurrence_matrix.csv` (0 ô lệch, `UNKNOWN = 0`, tổng `11.175.629` dòng).

| Cấu hình | I/O | Luồng | Tổng (ms) | I/O (ms) | Compute (ms) | Merge (ms) | Speedup vs `seq stream` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `sequential` | `stream` | 1 | 4467,3 | 268,3 | 4093,1 | 0,0 | 1,00× |
| `sequential` | `mmap` | 1 | 4828,4 | 0,2 | 4532,1 | 0,0 | 0,93× |
| `static` | `stream` | 12 | **988,2** | 78,2 | 707,0 | 107,8 | **4,52×** |
| `sharded` | `stream` | 12 | 1074,9 | 85,3 | 879,9 | **0,1** | 4,16× |
| `static` | `mmap` | 12 | 1146,9 | 0,2 | 753,9 | 107,7 | 3,90× |
| `guided` | `mmap` | 12 | 1170,3 | 0,2 | 733,2 | 143,2 | 3,82× |
| `sharded` | `mmap` | 12 | 1174,4 | 0,2 | 884,8 | **0,1** | 3,80× |
| `dynamic` | `mmap` | 12 | 1229,9 | 0,2 | 747,8 | 188,4 | 3,63× |

- **Truy vấn 3 giờ** (`081109 210000` – `081110 000000`, `690.750` dòng, `6,15%` file): `sequential stream` `244,8 ms` → `static stream (6t)` `89,0 ms` → `sharded stream (6t)` **`78,1 ms`** (`merge = 0,02 ms`).
