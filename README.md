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
│       ├── hdfs_common.h              # Parser HDFS, BlockMap phẳng, WinMap, Binary Search
│       ├── prog1_seq.c                # Tuần tự (đọc theo luồng 4 MB)
│       ├── prog1_omp.c                # Song song OpenMP (static / dynamic / guided, đọc 4 MB)
│       ├── prog1_omp_shard.c          # Bản thử nghiệm mở rộng (bounded local map + shard lock)
│       └── prog2_timewindow.c         # Thống kê độc lập theo cửa sổ thời gian
├── tests/
│   └── test_verify_all.py             # Kiểm chứng A1, A2, Binary Search và Oracle 575.061 × 29
├── scripts/
│   ├── prepare_benchmark_data.py      # Cắt tập 10% và 50% từ HDFS.log
│   ├── run_benchmarks.py              # Chạy benchmark (5 lần lặp + 1 lượt warm-up)
│   └── plot_results.py                # Xuất bảng CSV và 6 biểu đồ PNG 300 DPI
├── outputs/
│   ├── raw/                           # env_info.json, bench_a1.csv, bench_a2.csv
│   ├── statistics/
│   │   ├── table_full_1_5gb.csv       # Bảng Min/Max/Mean/Median/Speedup/Efficiency/Cost (1,5 GB)
│   │   ├── table_scaling_cost_efficiency.csv # Bảng Cost, Efficiency, Throughput (10%, 50%, 100%)
│   │   ├── chunk_sensitivity.csv      # Thử nghiệm kích thước chunk 1, 4, 8, 16, 64 MB
│   │   ├── query_bench.csv            # Benchmark truy vấn 3 giờ bằng Binary Search
│   │   ├── full_result/               # Kết quả thống kê toàn file HDFS.log
│   │   └── query_3h_result/           # Kết quả truy vấn mẫu 3 giờ
│   └── figures/                       # 6 biểu đồ 300 DPI đưa vào báo cáo
├── data/
│   ├── sample/HDFS_sample.log         # Mẫu 2.000 dòng
│   ├── benchmark/                     # Sinh bằng prep-data (ignored)
│   └── dataset/HDFS_v1/               # Dữ liệu gốc 1,47 GiB & Oracle (ignored)
├── Makefile
├── CONTRIBUTIONS.md
└── AI_USAGE.md
```

*(Ghi chú: `prog1_omp_shard.c` được giữ lại trong `src/` như bản thử nghiệm mở rộng khi giới hạn bộ nhớ cục bộ, không đưa vào bảng/biểu đồ chính.)*

## Biên dịch

Yêu cầu: GCC hỗ trợ C11 và OpenMP (Windows dùng WinLibs GCC + `mingw32-make`), Python 3 với `numpy`, `pandas`, `matplotlib`.

```bash
mingw32-make          # Biên dịch cả 5 chương trình vào build/
mingw32-make clean    # Xóa thư mục build/
```

## Cách chạy nhanh

```bash
# Bài A1
build\dot_product.exe 5000000 6

# Bài A2 - Tuần tự (đọc theo luồng 4 MB)
build\prog1_seq.exe data\dataset\HDFS_v1\HDFS.log --k 10 --window 3600 --out-dir out_seq

# Bài A2 - Song song OpenMP (chọn static | dynamic | guided, --chunk-mb)
build\prog1_omp.exe data\dataset\HDFS_v1\HDFS.log --threads 12 --method static --chunk-mb 4 --out-dir out_omp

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
mingw32-make plot         # Xuất bảng thống kê và 6 biểu đồ PNG
```

## Biểu đồ & bảng báo cáo đã xuất

- `outputs/figures/a1_speedup_efficiency.png` — Bài A1: Speedup & Efficiency.
- `outputs/figures/a2_log_insights.png` — Top-10 `EventId` & số sự kiện theo từng giờ (1,5 GB).
- `outputs/figures/a2_speedup_efficiency.png` — Speedup & Efficiency trên tập 100% (`static`, `dynamic`, `guided`).
- `outputs/figures/a2_scaling_by_size.png` — Speedup & Throughput theo kích thước dữ liệu (`10%`, `50%`, `100%`).
- `outputs/figures/a2_chunk_sensitivity.png` — Chiến lược chia `chunk` (`1, 4, 8, 16, 64 MB`, 6 luồng).
- `outputs/figures/a2_time_breakdown.png` — Time Breakdown 4 pha (`I/O`, `Compute`, `Merge`, `Top-k`).
- `outputs/statistics/table_full_1_5gb.csv` — Bảng đầy đủ `Min T`, `Max T`, `Mean T`, `Median T`, `Std`, `IQR`, `Speedup`, `Efficiency`, `Cost` trên 1,5 GB.
- `outputs/statistics/table_scaling_cost_efficiency.csv` — Bảng so sánh `Cost`, `Efficiency`, `Throughput` khi scale dữ liệu.

## Tóm tắt kết quả nổi bật (`HDFS.log` 100%, 5 lần lặp, đọc 4 MB)

- **Độ chính xác:** Khớp tuyệt đối **575.061 × 29 = 16.676.769** ô với `Event_occurrence_matrix.csv` (0 ô lệch, `UNKNOWN = 0`, tổng `11.175.629` dòng).

| Phương pháp | Luồng | Mean (ms) | Median (ms) | Speedup | Efficiency | Cost (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `sequential` | 1 | 5396,5 | 5392,0 | 1,00× | 1,00 | 5392,0 |
| `static` | 2 | 3130,8 | 3160,2 | 1,71× | 0,85 | 6320,4 |
| `static` | 4 | 2047,6 | 2037,2 | 2,65× | 0,66 | 8148,6 |
| `static` | 6 | 1908,3 | 1908,2 | 2,83× | 0,47 | 11448,9 |
| `static` | 12 | 1741,6 | 1729,1 | 3,12× | 0,26 | 20749,1 |
| `guided` | 12 | **1725,4** | **1689,7** | **3,19×** | 0,27 | 20276,8 |
| `dynamic` | 12 | 1873,9 | 1838,5 | 2,93× | 0,24 | 22061,8 |

- **Truy vấn 3 giờ bằng Binary Search** (`690.750` dòng, `6,15%` file): `sequential (1t)` `291,1 ms` → `static (6t)` **`133,3 ms`**.
