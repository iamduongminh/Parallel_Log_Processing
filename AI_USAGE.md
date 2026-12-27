# CÔNG KHAI SỬ DỤNG AI (`AI_USAGE.md`)

**Học phần:** Tính toán song song (MI4364) -- Học kỳ 2026.1  
**Đề tài:** Phân tích và thống kê log hệ thống HDFS bằng OpenMP  
**Nhóm thực hiện:** Dương Quang Minh (`20237362`), Nguyễn Anh Văn (`20237404`), Nguyễn Văn Việt (`20237407`)

---

## Lịch sử

### 1. Dương Quang Minh (`20237362`)

#### 1.1
- **Thời gian:** *(điền ngày)*
- **Người sử dụng:** Dương Quang Minh
- **Công cụ/mô hình:** *(điền công cụ/mô hình)*
- **Mục đích:** *(nêu bối cảnh, vấn đề gặp phải và điều cần giải quyết)*
- **Prompt hoặc tóm tắt prompt:**
  - *(ý 1)*
  - *(ý 2)*
  - *(ý 3)*
- **Kết quả:** *(tóm tắt kết quả nắm được hoặc thu được)*
- **Phần đã sử dụng:** *(nêu phần được đưa vào tài liệu/mã nguồn/thực nghiệm)*
- **Chỉnh sửa của nhóm:** *(nêu phần đã tự điều chỉnh hoặc chọn lọc lại)*
- **Kiểm chứng:** *(nêu cách chạy thử, đối chiếu hoặc kiểm tra kết quả)*
- **Commit/issue liên quan:** *(điền mã commit nếu có, hoặc ghi Không)*

#### 1.2
- **Thời gian:** *(điền ngày)*
- **Người sử dụng:** Dương Quang Minh
- **Công cụ/mô hình:** *(điền công cụ/mô hình)*
- **Mục đích:** *(nêu bối cảnh, vấn đề gặp phải và điều cần giải quyết)*
- **Prompt hoặc tóm tắt prompt:**
  - *(ý 1)*
  - *(ý 2)*
  - *(ý 3)*
- **Kết quả:** *(tóm tắt kết quả nắm được hoặc thu được)*
- **Phần đã sử dụng:** *(nêu phần được đưa vào tài liệu/mã nguồn/thực nghiệm)*
- **Chỉnh sửa của nhóm:** *(nêu phần đã tự điều chỉnh hoặc chọn lọc lại)*
- **Kiểm chứng:** *(nêu cách chạy thử, đối chiếu hoặc kiểm tra kết quả)*
- **Commit/issue liên quan:** *(điền mã commit nếu có, hoặc ghi Không)*

---

### 2. Nguyễn Anh Văn (`20237404`)

#### 2.1
- **Thời gian:** 17/12/2026 -- 21/12/2026
- **Người sử dụng:** Nguyễn Anh Văn
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Định hướng kiến trúc xử lý log HDFS cho Chủ đề 13, xác định cách tách pha truy vấn, cơ chế chia dữ liệu đa luồng, quản lý số luồng OpenMP và đánh giá độ khó bài toán trước khi cài đặt.
- **Prompt hoặc tóm tắt prompt:**
  - Phân tích việc truy vấn cửa sổ thời gian lần 1 có nên thực thi giống lần 2 không và có nên tổ chức index, partition cho log hệ thống.
  - So sánh việc chia chunk trong RAM/byte offset với đọc từng dòng lần lượt khi chạy đa luồng, cũng như lý do cần bảng đếm cục bộ (`local_map`) cho từng luồng.
  - Làm rõ giới hạn khi tạo 100 luồng phần mềm trên máy 12 luồng và cách OpenMP kết hợp `schedule(dynamic)` để cân bằng tải.
  - Đánh giá độ khó của bài toán khớp 29 sự kiện và đếm theo `blk_id` so với các bài toán mở rộng hơn (vòng đời block, shuffle, Top-K chuỗi).
- **Kết quả:** Chốt được kiến trúc tách pha xử lý và truy vấn, cơ chế chia chunk + `local_map` không khóa và cách điều phối `schedule(dynamic)` với số luồng khớp phần cứng.
- **Phần đã sử dụng:** Các quyết định thiết kế chia chunk, bảng đếm cục bộ và định hướng bài toán đưa vào `Spec.md`.
- **Chỉnh sửa của nhóm:** Nhóm tự chốt phạm vi thực hiện gồm Chương trình 1 (đếm `blk_id × E1..E29`, Top-K) và Chương trình 2 (thống kê theo `time_width`).
- **Kiểm chứng:** Đối chiếu lại với yêu cầu trong `docs/ttss_20261.md` và định dạng thực tế của `data/sample/HDFS_sample.log`.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 2.2
- **Thời gian:** 17/12/2026
- **Người sử dụng:** Nguyễn Anh Văn
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Xây dựng nguyên mẫu C tuần tự đầu tiên để kiểm chứng tốc độ nạp tệp log lên RAM và độ chính xác khi khớp 29 mẫu sự kiện của `HDFS_v1`.
- **Prompt hoặc tóm tắt prompt:**
  - Yêu cầu viết chương trình C tuần tự vào thư mục `prototype/`, đọc `HDFS_sample.log` lên RAM và phân loại theo 29 sự kiện chuẩn.
  - Hỏi lệnh biên dịch và chạy in kết quả thống kê Top-K trên PowerShell.
- **Kết quả:** Hoàn thiện và chạy thành công `prototype/seq_hdfs_classify.c`, khớp chính xác 2.000/2.000 dòng mẫu (`Unknown = 0`).
- **Phần đã sử dụng:** Logic tách phần nội dung log (`extract_content`) và khớp 29 sự kiện `E1..E29` không dùng regex.
- **Chỉnh sửa của nhóm:** Tách phần xử lý dùng chung sang `hdfs_common.h` khi chuyển vào `Van_prototype/`.
- **Kiểm chứng:** Biên dịch với `gcc -O2 -Wall -Wextra` không cảnh báo và chạy kiểm tra trên `data/sample/HDFS_sample.log`.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 2.3
- **Thời gian:** 22/12/2026
- **Người sử dụng:** Nguyễn Anh Văn
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Cài đặt đầy đủ Chương trình 1 (tuần tự, song song OpenMP) và Chương trình 2 (cửa sổ thời gian) theo `Spec.md`, kiểm thử ma trận benchmark và sửa lỗi biên dịch/biên chunk.
- **Prompt hoặc tóm tắt prompt:**
  - Yêu cầu viết mã nguồn vào `Van_prototype/` theo mô tả trong `Spec.md` (`hdfs_common.h`, `prog1_seq.c`, `prog1_omp.c`, `prog2_timewindow.c`, `Makefile`).
  - Yêu cầu chạy benchmark trên `500MB`, `1GB` và `FULL` (`HDFS.log`) kèm các chỉ số Speedup, Efficiency và Cost.
  - Trao đổi về mô hình tổng quát `Partition – Clause – Key – Ops` liên hệ với cách ước lượng cardinality và dựng DAG trong Spark.
  - Hỏi nguyên nhân lỗi linker `crtexewin` khi biên dịch `Vector_dot/dot_product.c`.
- **Kết quả:** Hoàn thiện bộ chương trình chính, phát hiện và sửa được lỗi bỏ sót 2 dòng ở biên chunk 4 MB (`11.175.627` vs `11.175.629`) bằng kỹ thuật đọc lùi 1 byte kiểm tra `\n`.
- **Phần đã sử dụng:** Toàn bộ các tệp `hdfs_common.h`, `prog1_seq.c`, `prog1_omp.c`, `prog2_timewindow.c`, `Makefile` và bảng kết quả kiểm chứng.
- **Chỉnh sửa của nhóm:** Nhóm bổ sung thêm phiên bản `prog1_omp_shard.c` (bảng cục bộ có trần + 64 shard toàn cục) và rà soát lại nhánh Git trước khi commit.
- **Kiểm chứng:** Đối chiếu đầu ra `SEQ`, `OMP` và `prog2_timewindow` trên toàn bộ `HDFS.log` (~1,5 GB): khớp 100% `11.175.629` dòng, `575.061` `blk_id` và `39` cửa sổ giờ.
- **Commit/issue liên quan:** `e030948` (nhánh `Van_Prototype`).

#### 2.4
- **Thời gian:** 23/12/2026
- **Người sử dụng:** Nguyễn Anh Văn
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Kiểm tra nghi ngờ `1GB` chạy nhanh hơn `500MB` ở lượt đo đầu tiên do nhiễu hệ thống/cache và làm rõ bản chất thời gian `T_io` đang đo qua OS Page Cache.
- **Prompt hoặc tóm tắt prompt:**
  - Yêu cầu chạy lại benchmark cô lập riêng trên `1GB`, sau đó chạy tiếp trên `500MB` và `FULL` (~1,5 GB).
  - Hỏi ý nghĩa cảnh báo `LF will be replaced by CRLF` khi dùng Git trên Windows.
  - Làm rõ `T_io` của `fread()` đang đo đường đi từ đĩa lên page cache hay chỉ đọc từ warm page cache trong RAM.
- **Kết quả:** Xác nhận bất thường ban đầu do tải nền ở lượt `500MB`; số liệu chạy lại ổn định tuyến tính (`2,24 s → 4,93 s → 6,59 s`) và chỉ ra nút thắt Amdahl ở `T_write` CSV cùng trạng thái warm page cache.
- **Phần đã sử dụng:** Các tệp số liệu `summary_1gb_only.csv`, `summary_500_full.csv` và ghi chú điều kiện thực nghiệm cho báo cáo.
- **Chỉnh sửa của nhóm:** Lựa chọn bộ số liệu sạch sau khi vá lỗi biên chunk và bổ sung giải thích trung thực về cache của hệ điều hành.
- **Kiểm chứng:** Mỗi cấu hình chạy lặp 5 lần và tự động đối chiếu số dòng khớp, số `blk_id` với bản tuần tự.
- **Commit/issue liên quan:** `e030948` (nhánh `Van_Prototype`).

#### 2.5
- **Thời gian:** 23/12/2026 -- 26/12/2026
- **Người sử dụng:** Nguyễn Anh Văn
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Khảo sát và xây dựng bản đếm tuần tự cho bộ dữ liệu lớn `HDFS_v2` (51 tệp, `28,60 GiB`) khi chưa biết trước số lượng `blk_id`, khoảng thời gian lẫn số lượng `EventType`, đồng thời tối ưu bước Top-K bằng Min-Heap.
- **Prompt hoặc tóm tắt prompt:**
  - Hỏi cách xử lý 16--28 GB log nhiều tệp khi giới hạn RAM 1--2 GB, chưa biết trước `blk_id` và `range time`.
  - Yêu cầu viết chương trình khảo sát `EventType`, bỏ `LEVEL`/`Component`, loại UUID/`DS-`/`CID-`/`0x<hex>` để giữ lại khung `msg_skeleton` chính.
  - Yêu cầu đếm `blk_id` phân biệt trên 5 tệp, viết bản tuần tự đếm đồng thời `EventType` và `blk_id` bằng cấu trúc thưa `PairMap`.
  - Yêu cầu thay `qsort` ở bước Top-K bằng Min-Heap kích thước `K` và chạy lại trên toàn bộ 28,60 GiB.
- **Kết quả:** Xử lý trọn 51 tệp (`28,60 GiB`, `125.031.545` dòng, `2.460.805` `blk_id`, `355` event type, `20.538.887` cặp) chỉ tốn `832,2 MiB` RAM; Min-Heap `K = 20` giảm bộ nhớ phụ xuống `320 bytes` và hoàn tất trong `0,0255 s`.
- **Phần đã sử dụng:** Các tệp thử nghiệm `hdfs_v2_profile.c`, `hdfs_v2_count_blk.c`, `hdfs_v2_seq_count.c` và CSV thống kê `v2_all_events.csv`, `v2_all_blocks.csv`.
- **Chỉnh sửa của nhóm:** Nhóm chủ động định hướng bỏ `LEVEL`/`Component`, lọc UUID để thu gọn event type và chuyển thuật toán Top-K sang Min-Heap.
- **Kiểm chứng:** Biên dịch `-O2 -Wall -Wextra` không cảnh báo và đối chiếu Top-20 `blk_id` giữa bản `qsort` và bản Min-Heap khớp 100%.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 2.6
- **Thời gian:** 26/12/2026 -- 27/12/2026
- **Người sử dụng:** Nguyễn Anh Văn
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Rà soát sâu từng dòng mã nguồn để chuẩn bị bảo vệ, so sánh cơ chế `omp` vs `omp_shard`, làm rõ đường đi I/O `fread()` so với `mmap()` và hợp nhất các script benchmark Python thành một công cụ dòng lệnh duy nhất.
- **Prompt hoặc tóm tắt prompt:**
  - Hỏi chi tiết từng nhóm hàm trong `hdfs_common.h` (`#ifdef _WIN32`, `file_seek64`, `off_t`, `contains_n`, `memcmp`, `static inline`, `parse_timestamp`, `packed_ts_to_sec`, `BlockMap`, `block_map_grow`, Min-Heap) và yêu cầu comment từng dòng `prog1_seq.c`.
  - Làm rõ cơ chế `critical(chunk_alloc)`, căn ranh giới `\n`, `flush_local_to_shards`, `packed_indices`, `omp_set_lock` / `omp_test_lock` và cách kiểm soát RAM theo luồng.
  - Thử nghiệm 3 biến thể `HDFS_v2` (`v2_common.h`, `v2_seq.c`, `v2_omp_global.c`, `v2_omp_shard.c`) và gộp `run_bench_1gb.py`, `run_bench_500_full.py` cùng `run_benchmark.py` thành 1 script CLI duy nhất.
  - Phân tích cơ chế copy dữ liệu của `fread()` khối 4 MB (cold-cache vs warm-cache, bypass buffer `FILE*`) so với `mmap()` / `MapViewOfFile()`.
- **Kết quả:** Nắm rõ cơ chế nội tại của toàn bộ mã nguồn, kiểm chứng khớp 100% cả 3 chế độ `HDFS_v2` trên 2 tệp đầu tiên (`SHARD` nhanh hơn và tốn ít RAM hơn 4,2× so với `GLOBAL`) và hợp nhất thành công script CLI `run_benchmark.py`.
- **Phần đã sử dụng:** Script `Van_prototype/run_benchmark.py`, các tệp `v2_common.h`, `v2_seq.c`, `v2_omp_global.c`, `v2_omp_shard.c` và nội dung giải thích kỹ thuật cho phần báo cáo.
- **Chỉnh sửa của nhóm:** Nhóm tự rà soát kiến thức, xóa 2 script benchmark cũ dư thừa và dừng lượt chạy 28,6 GiB bị chậm ở cấu hình `V2_OMP_GLOBAL P=8`.
- **Kiểm chứng:** Kiểm tra `python run_benchmark.py --help` và đối chiếu kết quả chạy 3 chế độ `HDFS_v2` trên 2 tệp đầu (`1,032 GiB`, `4.530.994` dòng).
- **Commit/issue liên quan:** Không (thực hiện cục bộ, sau commit `e030948`).

---

### 3. Nguyễn Văn Việt (`20237407`)

#### 3.1
- **Thời gian:** 07/12/2026 -- 08/12/2026
- **Người sử dụng:** Nguyễn Văn Việt
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Ban đầu, nhóm chưa hình dung rõ cần xử lý log HDFS theo những bước nào và phải hoàn thành những sản phẩm gì. Cần xác định phạm vi công việc và cách vận dụng kiến thức tính toán song song vào đề tài.
- **Prompt hoặc tóm tắt prompt:**
  - Tổng hợp yêu cầu của học phần và đối chiếu với nội dung đề tài.
  - Phân tích các bước cần thực hiện, từ tìm hiểu dữ liệu, xác định yêu cầu thống kê đến thiết kế, cài đặt và đánh giá chương trình.
  - Làm rõ bài toán và hướng tiếp cận trước khi bắt đầu viết mã.
- **Kết quả:** Xác định được các công việc chính và trình tự triển khai đề tài.
- **Phần đã sử dụng:** Lộ trình thực hiện và bản mô tả ban đầu về dự án.
- **Chỉnh sửa của nhóm:** Bỏ phần ôn tập không liên quan, tập trung vào bài toán phân tích log HDFS.
- **Kiểm chứng:** Đối chiếu các công việc đã xác định với yêu cầu của học phần.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 3.2
- **Thời gian:** 08/12/2026 -- 09/12/2026
- **Người sử dụng:** Nguyễn Văn Việt
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Dòng log có nhiều trường thông tin nối tiếp nhau, nếu hiểu nhầm các trường này thì việc thống kê có thể bị sai. Cần xác định trường nào dùng để nhận diện khối dữ liệu và chọn cách phân tích chuỗi phù hợp với lượng log lớn.
- **Prompt hoặc tóm tắt prompt:**
  - Giải thích cấu trúc một dòng log HDFS và ý nghĩa của từng trường.
  - Làm rõ sự khác nhau giữa mã tiến trình và mã khối dữ liệu, trường nào phù hợp để theo dõi các sự kiện của cùng một khối.
  - So sánh cách tách chuỗi thủ công với biểu thức chính quy khi xử lý nhiều dòng log.
- **Kết quả:** Hiểu được cấu trúc dữ liệu và vai trò của mã khối dữ liệu; chọn cách tách chuỗi thủ công thay cho biểu thức chính quy trong phần xử lý chính.
- **Phần đã sử dụng:** Ghi chú về cấu trúc các trường dữ liệu và hướng xây dựng bộ phân tích log.
- **Chỉnh sửa của nhóm:** Xác định log thô là dữ liệu đầu vào; các bảng thống kê có sẵn chỉ dùng để đối chiếu.
- **Kiểm chứng:** Đối chiếu cách hiểu với các dòng log mẫu và dữ liệu mô tả sự kiện.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 3.3
- **Thời gian:** 17/12/2026 -- 18/12/2026
- **Người sử dụng:** Nguyễn Văn Việt
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Trước khi thiết kế cách chia dữ liệu, cần kiểm tra log thực tế có những loại thành phần nào, độ dài các dòng ra sao và thứ tự thời gian có được giữ đúng hay không. Những đặc điểm này ảnh hưởng trực tiếp đến cách đọc và xử lý dữ liệu.
- **Prompt hoặc tóm tắt prompt:**
  - Khảo sát toàn bộ log để thống kê độ dài dòng, các mức độ cảnh báo, thành phần phát sinh log và thứ tự thời gian.
  - Tìm những dòng có nội dung bất thường, đặc biệt là các trường hợp mã khối dữ liệu xuất hiện lặp lại.
  - Giải thích những kết quả khảo sát nào cần lưu ý khi thiết kế bộ đọc và phân tích log.
- **Kết quả:** Xác định được các đặc điểm chính của dữ liệu thực tế, gồm 9 thành phần, hai mức `INFO` và `WARN`, thứ tự thời gian không giảm và một số dòng xóa khối có mã khối lặp lại.
- **Phần đã sử dụng:** Kết quả khảo sát để điều chỉnh cách đọc dòng và lấy thông tin mã khối dữ liệu.
- **Chỉnh sửa của nhóm:** Cập nhật mô tả dữ liệu theo kết quả khảo sát; với dòng có nhiều mã khối, chỉ lấy mã xuất hiện đầu tiên.
- **Kiểm chứng:** Chạy chương trình khảo sát trên toàn bộ log và kiểm tra lại các trường hợp bất thường được phát hiện.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 3.4
- **Thời gian:** 21/12/2026 -- 22/12/2026
- **Người sử dụng:** Nguyễn Văn Việt
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Bài toán A2 có nhiều yêu cầu thống kê khác nhau. Nếu mỗi yêu cầu đọc log riêng sẽ phải lặp lại việc đọc dữ liệu; còn nếu chia dữ liệu hoặc cập nhật kết quả không hợp lý thì có thể bị đứt dòng, tranh chấp dữ liệu hoặc sai kết quả Top-k. Cần tìm cách xử lý các yêu cầu trong cùng một lượt đọc.
- **Prompt hoặc tóm tắt prompt:**
  - Phân tích cách kết hợp các yêu cầu thống kê trong một lượt đọc log.
  - So sánh quét tuần tự với tìm kiếm nhị phân cho truy vấn theo khoảng thời gian, kể cả trường hợp nhiều dòng có cùng mốc giây.
  - Thiết kế cách chia dữ liệu theo ranh giới dòng, lưu kết quả riêng cho từng luồng trước khi hợp nhất và so sánh ba cách phân lịch `static`, `dynamic`, `guided` trong OpenMP.
  - Phân tích vì sao cần hợp nhất kết quả đầy đủ trước khi chọn Top-k toàn cục.
- **Kết quả:** Hình thành thiết kế xử lý gồm 4 pha theo PCAM, xác định phần nào chạy song song và phần nào cần đồng bộ, hợp nhất.
- **Phần đã sử dụng:** Sơ đồ xử lý 4 pha, cách chia dữ liệu theo ranh giới dòng và cách lưu kết quả riêng cho từng luồng.
- **Chỉnh sửa của nhóm:** Bổ sung Top-k sự kiện trong từng cửa sổ thời gian và chọn tìm kiếm nhị phân cho truy vấn theo khoảng.
- **Kiểm chứng:** Dùng ví dụ để kiểm tra trường hợp chọn Top-k quá sớm và ước lượng bộ nhớ cần cho các phần thống kê.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 3.5
- **Thời gian:** 23/12/2026
- **Người sử dụng:** Nguyễn Văn Việt
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Sau khi có thiết kế, cần chuyển thành chương trình có thể chạy và so sánh bản tuần tự với bản song song. Cách đo cũng cần hạn chế ảnh hưởng của bộ nhớ đệm và các ứng dụng chạy nền để kết quả đáng tin cậy hơn.
- **Prompt hoặc tóm tắt prompt:**
  - Tham khảo cách chia chương trình thành các phần: định nghĩa dữ liệu, phân tích dòng log, xử lý tuần tự và xử lý song song bằng OpenMP.
  - Hỏi cách chuyển mốc thời gian sang số nguyên an toàn khi chạy nhiều luồng và cách đo riêng từng công đoạn.
  - Đề xuất cách đo lặp, có lượt làm nóng bộ nhớ đệm và dùng trung vị cùng độ phân tán để tổng hợp kết quả.
- **Kết quả:** Hoàn thiện chương trình tuần tự và song song, kèm công cụ kiểm thử và tổng hợp kết quả đo trên nhiều kích thước dữ liệu.
- **Phần đã sử dụng:** Cách chia mã nguồn, phần chuyển đổi thời gian và quy trình đo, kiểm thử.
- **Chỉnh sửa của nhóm:** Chạy lại các lượt đo khi đã tắt những ứng dụng nền không cần thiết để kết quả ổn định hơn.
- **Kiểm chứng:** So sánh đầu ra của bản tuần tự và các bản song song, đối chiếu số liệu sự kiện với dữ liệu chuẩn và kiểm tra truy vấn thời gian.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 3.6
- **Thời gian:** 24/12/2026
- **Người sử dụng:** Nguyễn Văn Việt
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Kết quả chạy thử cho thấy tăng số luồng không giúp chương trình nhanh lên tương ứng. Cần tìm hiểu thời gian bị tốn ở khâu đọc dữ liệu hay gộp kết quả, đồng thời xem cách lưu thống kê có còn phù hợp khi số lượng khối dữ liệu tăng lên hay không.
- **Prompt hoặc tóm tắt prompt:**
  - Phân tích nguyên nhân bước gộp bảng thống kê bị chậm và so sánh cách gộp tuần tự với gộp song song.
  - Tìm hiểu việc ánh xạ tệp vào bộ nhớ có thể giảm thời gian đọc dữ liệu hay không.
  - Xem xét các cách xử lý khi dữ liệu quá lớn, không thể giữ toàn bộ kết quả trong bộ nhớ.
- **Kết quả:** Thử nghiệm cho thấy cách đọc bằng ánh xạ bộ nhớ giúp giảm thời gian đọc, trong khi gộp song song theo cây chậm hơn cách gộp tuần tự ở dữ liệu hiện tại.
- **Phần đã sử dụng:** Cách xuất ma trận thống kê theo khối dữ liệu và phần phân tích các hướng mở rộng khi dữ liệu lớn hơn.
- **Chỉnh sửa của nhóm:** Giữ cách gộp tuần tự làm mặc định sau khi so sánh kết quả thực nghiệm.
- **Kiểm chứng:** Chạy đối chiếu các phương án và so sánh ma trận kết quả với dữ liệu chuẩn.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 3.7
- **Thời gian:** 25/12/2026 -- 26/12/2026
- **Người sử dụng:** Nguyễn Văn Việt
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Trước buổi trình bày ngày 26/12/2026, cần rà soát lại các câu hỏi phản biện chuyên sâu về kết quả đo thực nghiệm, đặc biệt là tác động của kích thước phần công việc (*chunk*) đến thời gian điều phối và bước gộp kết quả giữa các phương án đã cài đặt.
- **Prompt hoặc tóm tắt prompt:**
  - Tổng hợp các điểm kỹ thuật dễ được hỏi sâu khi bảo vệ để rà soát lại cách giải thích rõ ràng, mạch lạc.
  - Phân tích ảnh hưởng của kích thước mỗi phần công việc (*chunk*) đến chi phí điều phối và hiện tượng dữ liệu của cùng một khối bị chia cho nhiều luồng.
  - Luyện tập trả lời các tình huống phản biện về lý do chọn cấu hình thực nghiệm và giới hạn của giải pháp hiện tại.
- **Kết quả:** Chuẩn bị vững hơn cho buổi thuyết trình và bổ sung được nhận xét thực nghiệm về ảnh hưởng của kích thước phần công việc.
- **Phần đã sử dụng:** Các gạch đầu dòng rà soát kiến thức và phần nhận xét bổ sung về kích thước *chunk*.
- **Chỉnh sửa của nhóm:** Chạy thêm các mức kích thước phần công việc để có kết quả thực tế đối chiếu khi trả lời câu hỏi.
- **Kiểm chứng:** Kiểm tra lại số liệu đo bổ sung và kết quả đầu ra ở chế độ tuần tự, song song và truy vấn theo khoảng thời gian.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

#### 3.8
- **Thời gian:** 22/12/2026 -- 27/12/2026
- **Người sử dụng:** Nguyễn Văn Việt
- **Công cụ/mô hình:** Antigravity (Gemini)
- **Mục đích:** Ở giai đoạn cuối, nhóm cần đưa nội dung thiết kế và kết quả thực nghiệm lên slide, đồng thời chuẩn bị khung báo cáo. Cần sắp xếp nội dung dễ theo dõi và bảo đảm số liệu trong tài liệu khớp với kết quả đã chạy.
- **Prompt hoặc tóm tắt prompt:**
  - Hỗ trợ sắp xếp nội dung slide và tách những trang có quá nhiều thông tin.
  - Tạo khung báo cáo LaTeX theo từng chương để nhóm bổ sung nội dung.
  - Chỉnh bố cục trang bìa và rà soát phần khai báo sử dụng AI theo mẫu của học phần.
- **Kết quả:** Hoàn thành bộ slide đã sử dụng trong buổi trình bày và khung báo cáo để nhóm tiếp tục bổ sung nội dung.
- **Phần đã sử dụng:** Bố cục slide, sơ đồ minh họa và khung đề mục báo cáo.
- **Chỉnh sửa của nhóm:** Điều chỉnh trang bìa, rút gọn nội dung trên slide và rà soát lại phần chữ cùng số liệu.
- **Kiểm chứng:** Biên dịch thử báo cáo PDF và đối chiếu số liệu trong tài liệu với kết quả thực nghiệm.
- **Commit/issue liên quan:** Không (thực hiện cục bộ).

---

## Tuyên bố
Nhóm chịu trách nhiệm về tính đúng đắn, bản quyền, số liệu thực nghiệm và mọi nội dung đã nộp. Toàn bộ số liệu benchmark, bảng thống kê và biểu đồ đều được chạy thực tế trên máy thí nghiệm của nhóm.
