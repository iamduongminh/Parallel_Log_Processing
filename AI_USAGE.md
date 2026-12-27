# CÔNG KHAI SỬ DỤNG AI (`AI_USAGE.md`)

**Học phần:** Tính toán song song (MI4364) -- Học kỳ 2026.1  
**Đề tài:** Phân tích và thống kê log hệ thống HDFS bằng OpenMP  
**Nhóm thực hiện:** Dương Quang Minh (`20237362`), Nguyễn Anh Văn (`20237404`), Nguyễn Văn Việt (`20237407`)

---

## Lịch sử

### 1. Dương Quang Minh (`20237362`)

#### 1.1
- **Thời gian:** `09/11/2026` *(ghi nhận từ phiên trao đổi trước, không nằm trong đoạn chat hiện tại)*
- **Người sử dụng:** Dương Quang Minh
- **Công cụ/mô hình:** Gemini
- **Mục đích:** Định dạng lại bản yêu cầu đồ án môn Tính toán song song (Chủ đề 13 — xử lý và thống kê log hệ thống, PCAM, benchmark tuần tự/song song, quy định sử dụng AI) sang Markdown rõ ràng để đưa vào tài liệu nhóm (`docs/ttss_20261.md`).
- **Prompt hoặc tóm tắt prompt:**
  - Chuyển nội dung đề bài Chủ đề 13 sang định dạng Markdown có phân cấp heading lớn, dễ đọc.
  - Xuất đoạn mã Markdown hoàn chỉnh để chép vào tài liệu dự án.
  - Hỏi cách xuất PDF không bị bật hộp thoại presentation mode trên Okular và lệnh xuất PDF qua dòng lệnh Linux.
- **Kết quả:** Thu được bản Markdown hoàn chỉnh cho đề bài Chủ đề 13 cùng quy định `AI_USAGE.md` và hướng dẫn xuất tài liệu PDF trên Linux.
- **Phần đã sử dụng:** Nội dung cấu trúc Markdown lưu tại `docs/ttss_20261.md` và mẫu mục `Lịch sử` trong `AI_USAGE.md`.
- **Chỉnh sửa của nhóm:** Rà soát và đối chiếu lại tên mục, tiêu chí đánh giá và khung phân công thành viên cho khớp thực tế đồ án.
- **Kiểm chứng:** Kiểm tra lại toàn bộ tiêu chí đầu ra của Chủ đề 13 và mở thử bản PDF sau khi xuất.
- **Commit/issue liên quan:** Không ghi nhận trong đoạn chat này (cần tra `git log` của `docs/ttss_20261.md`).

#### 1.2
- **Thời gian:** `23/12/2026` *(suy theo dấu thời gian file sinh ngay sau bước này; nếu chạy sớm hơn thì chỉnh lại ngày thực tế)*
- **Người sử dụng:** Dương Quang Minh
- **Công cụ/mô hình:** Gemini
- **Mục đích:** Kiểm tra xem thư mục `scripts/` đã đủ bộ script cho pipeline `HDFS.log` hay chưa và viết bù nội dung cho file `scripts/setup_env.sh` đang trống (0 dòng).
- **Prompt hoặc tóm tắt prompt:**
  - Liệt kê 10 file trong `scripts/` và hỏi đã đủ file chưa, lưu ý còn vài file chưa có code.
  - Gửi kết quả `wc -l scripts/* tests/*` cho thấy 9 file trong `scripts/` và 2 file trong `tests/` đã có code (`1,357` dòng tổng), riêng `scripts/setup_env.sh` là `0` dòng.
- **Kết quả:** Xác nhận đã đủ 10/10 file trong `scripts/` và 2 file kiểm thử (`tests/verify_cases.sh` 31 dòng, `tests/verify_oracle.py` 437 dòng); nhận mã nguồn `scripts/setup_env.sh` (hỗ trợ `--no-apt`, `--no-venv`, `--venv-dir`, kiểm tra `g++`/`make`/`lscpu`/Python, kiểm tra biên dịch C++17 + `-fopenmp`, khởi tạo thư mục, `chmod +x`, tạo `.venv` và cài `requirements.txt`).
- **Phần đã sử dụng:** Đưa nội dung `scripts/setup_env.sh` vào repo trên nhánh `feat/minh-prototype` và kích hoạt môi trường ảo `.venv` để chạy các script Python trong pipeline.
- **Chỉnh sửa của nhóm:** Giữ nguyên 9 script còn lại và 2 file kiểm thử đã có sẵn; sử dụng trực tiếp môi trường `.venv` khi chạy thực nghiệm.
- **Kiểm chứng:** Chạy `wc -l scripts/* tests/*` để khoanh vùng đúng file trống trước khi bổ sung; sau đó chạy trơn tru các script Python (`verify_oracle.py`, `analyze_results.py`, `plot_figures.py`) bên trong `(.venv)`.
- **Commit/issue liên quan:** Chưa commit tại thời điểm kiểm tra (`git status` ghi nhận `modified: scripts/setup_env.sh` trên nhánh `feat/minh-prototype`).

#### 1.3
- **Thời gian:** `23/12/2026` *(file mẫu sinh ra ghi mốc `Dec 23 19:10`)*
- **Người sử dụng:** Dương Quang Minh
- **Công cụ/mô hình:** Gemini
- **Mục đích:** Xây dựng quy trình lệnh kiểm thử đúng đắn cho bài toán đếm số lượng event và tìm top-k trên `HDFS.log`, chạy thực nghiệm trên máy cá nhân (`Intel Core i5-8350U`, 4 core vật lý / 8 luồng logic, 15.50 GiB RAM, Ubuntu 26.04.1 LTS, GCC 15.2.0) và thống kê kết quả.
- **Prompt hoặc tóm tắt prompt:**
  - Nhờ hướng dẫn thứ tự lệnh kiểm thử từ nhỏ đến lớn cho các bài toán đã nêu.
  - Dán toàn bộ log chạy thực tế (`prepare_data.sh`, `make clean && make`, `verify_cases.sh`, `verify_oracle.py`, `run_full_queries.sh` với `REPEATS=1` và `REPEATS=5`, `wc -l`, `bench.sh` rút gọn, `analyze_results.py`, `plot_figures.py`) và yêu cầu thống kê kết quả.
- **Kết quả:** Thu được bảng tổng hợp đầy đủ gồm phân bố Top-10 event (`11,134,417 / 11,175,629` dòng, `99.63%`), hiệu năng `REPEATS=5` trên `1,504.88 MiB` (`p=4`, `chunk=16384 KiB`, `95` chunks): `total` đạt `3.48×` (`0.4965s → 0.1427s`, `E=86.99%`), `event` đạt `3.30×` (`1.2215s → 0.3705s`, `E=82.42%`), `block --top 10` đạt `3.35×` (`3.0711s → 0.9162s`, `E=83.80%`), `block-event --top 10` đạt `2.35×` (`3.9154s → 1.6641s`, `E=58.82%` do `merge=0.1242s` và `rank=0.2047s`), đồng thời chỉ ra lý do đoạn Python đối chiếu `full_event_counts.csv` in `0` / `[]` (đọc cột cuối `r[-1]` không phải số nguyên).
- **Phần đã sử dụng:** Chạy thực tế toàn bộ lệnh kiểm thử, tạo tập dữ liệu cắt (`1,000`, `200,000`, `2,000,000` dòng và toàn file `11,175,629` dòng), sinh dữ liệu `outputs/raw/results.csv`, `outputs/statistics/*` và 5 biểu đồ `fig1`–`fig5` (`.pdf`/`.png`) trong `outputs/figures/`.
- **Chỉnh sửa của nhóm:** Chạy bổ sung `REPEATS=5` cho `run_full_queries.sh` sau lượt kiểm chứng `REPEATS=1`; chỉ chạy `bench.sh` bản rút gọn (`REPEATS=1 WARMUP=0 THREADS="1 4"`, 42 cấu hình) để kiểm tra luồng đầu-cuối, để dành lần chạy `REPEATS=5` chính thức khi đóng ứng dụng nền.
- **Kiểm chứng:** Biên dịch `make clean && make` với `-O3 -std=c++17 -march=native -fopenmp -Wall -Wextra -Wpedantic` không cảnh báo; `tests/verify_cases.sh` in `ALL EDGE TESTS PASSED.`; `tests/verify_oracle.py` đạt `10/10 passed` trên cả mẫu `1,000` và `200,000` dòng; `run_full_queries.sh` báo `Verify: seq == omp : OK`, `bad_dt=0`, `unclassified=0`, `no_block=0`; `wc -l` đạt `11,175,629` với byte cuối `0a` khớp tuyệt đối `full_total_events.txt`. Riêng lệnh Python cộng cột `count` trong `full_event_counts.csv` chưa chạy lại với đúng tên cột header.
- **Commit/issue liên quan:** Chưa commit (`outputs/` và `data/sample/hdfs_sample_1000.log` đang ở trạng thái untracked trên nhánh `feat/minh-prototype`).

#### 1.4
- **Thời gian:** `23/12/2026 – 27/12/2026` *(nằm trong đoạn chat hiện tại)*
- **Người sử dụng:** Dương Quang Minh
- **Công cụ/mô hình:** Gemini
- **Mục đích:** So sánh kết quả thực nghiệm máy cá nhân với bảng kết quả `FULL` chạy trên máy thành viên khác và xác nhận ranh giới giữa Computation và Communication trong quy trình PCAM.
- **Prompt hoặc tóm tắt prompt:**
  - Gửi ảnh bảng benchmark `FULL` (`1,504.88 MiB / 11.17M` dòng) từ máy khác và nhờ so sánh với lượt chạy `REPEATS=5` trên máy `i5-8350U`.
  - Gửi ảnh slide `5.4. Truyền thông` (mô hình hình sao và cây nhị phân cho bài toán tính tổng) và hỏi bước Communication trong bài toán thống kê log là lúc đếm hay lúc gộp kết quả sau khi đếm theo `block_id` và `event_type`.
- **Kết quả:** Đối chiếu định lượng tốc độ, hiệu suất, hệ số Amdahl (`f_s ≈ 52–58%` ở bảng máy khác so với `~5–23%` trên máy cá nhân) và nêu bất thường `OMP P=1` chậm `2.31×` so với `SEQ P=1` (`18.3054s` vs `7.9114s`, `SD = 13.6379s`), đồng thời làm rõ đếm cục bộ trên bảng nhớ riêng là computation còn gộp bảng đếm (`reduction`, pha `merge` theo shard) và căn biên `\n` giữa chunk mới là communication.
- **Phần đã sử dụng:** Định hướng phân tích mục PCAM (tách computation khỏi communication), cách diễn giải nút thắt Amdahl ở `block-event` và cảnh báo không ghép trực tiếp hai bảng số liệu khi chưa đồng bộ truy vấn/phạm vi đo I/O.
- **Chỉnh sửa của nhóm:** Chưa kết luận so sánh phần cứng giữa hai máy cho đến khi đối chiếu xong phạm vi `T_total` và mã nguồn nhánh của đồng đội.
- **Kiểm chứng:** Tính lại trực tiếp `E = S/p`, `f_s`, `CV` và throughput (`1,504.88 MiB ≈ 1.470 GiB`) từ số liệu ảnh; đối chiếu khái niệm PCAM với cách cài đặt `local_maps`, `block_map_merge` trong `hdfs_common.h`, `prog1_omp.c` và số đo pha `merge` thực tế (`0.0192s` cho `block`, `0.1242s` cho `block-event`).
- **Commit/issue liên quan:** Không có (nội dung phân tích phục vụ báo cáo và slide).

#### 1.5
- **Thời gian:** `23/12/2026 – 27/12/2026` *(lưu ý: trước đó ngày `23/12/2026` đã có một phiên xử lý lỗi `HEAD detached at origin/Van_Prototype`)*
- **Người sử dụng:** Dương Quang Minh
- **Công cụ/mô hình:** Gemini
- **Mục đích:** Kéo nhánh `Van_Prototype` về máy an toàn khi `feat/minh-prototype` đang có nhiều file chưa commit, quay lại `main`, và đọc hiểu/rà soát toàn bộ mã nguồn cùng script benchmark trong `Van_prototype/`.
- **Prompt hoặc tóm tắt prompt:**
  - Gửi ảnh trang GitHub Branches và `git status` trên `feat/minh-prototype`, hỏi cách kéo nhánh `Van_protype` về và cách quay trở lại nhánh `main`.
  - Gửi cây thư mục và lần lượt đính kèm `Spec.md`, `AI_prompt.md`, `ttss_20261.md`, `overview.md`, `Makefile`, `hdfs_common.h`, `prog1_seq.c`, `prog1_omp.c`, `prog1_omp_shard.c`, `prog2_timewindow.c`, cùng 4 script Python (`finish_500_full.py`, `run_bench_1gb.py`, `run_bench_500_full.py`, `run_benchmark.py`) để đọc hiểu và rà soát lỗi.
- **Kết quả:** Xác định đúng tên nhánh phân biệt hoa/thường (`Van_Prototype`, đi trước `main` 2 commit), nắm luồng lưu/cất thay đổi trước khi `git switch`, và phát hiện các lỗi kỹ thuật cụ thể trong `Van_prototype`: dùng `_strtoi64` phụ thuộc Windows dù `Makefile` gọi `gcc` (`-O2`, `del /Q`); lệch phạm vi đo `T_total` / `t_core` giữa `SEQ` (gồm `t_io`) và `OMP` (không cộng `t_io` vào `T_total`); biến `ok_all` tích lũy sai trong 3 runner Python; `finish_500_full.py` trỏ cứng đường dẫn `task-144.log` ngoài repo và ghép 2 công thức `t_core`; `prog1_omp_shard.c` thiếu lọc `[A, B]` và chưa kiểm tra giá trị trả về khi thêm lại sau flush.
- **Phần đã sử dụng:** Dùng báo cáo rà soát làm cơ sở quyết định giữ `src/hdfs_log_analytics/` làm lõi benchmark chính, học hỏi ý tưởng `prog2_timewindow.c` (cửa sổ thời gian) và chuẩn hóa lại phép đo trước khi gộp nhánh.
- **Chỉnh sửa của nhóm:** Tự chọn phương án lưu/cất tạm nhánh `feat/minh-prototype` và chưa gộp trực tiếp `Van_prototype` vào `main`.
- **Kiểm chứng:** Đối chiếu trực tiếp từng phát hiện trên mã nguồn đính kèm và trạng thái thực tế từ `git status` / ảnh GitHub Branches (`Behind 0 | Ahead 2`). Chưa biên dịch hoặc vá lại mã trong `Van_prototype/` trên Linux ở phiên này.
- **Commit/issue liên quan:** Nhánh `Van_Prototype` (2 commit đi trước `main`; chưa ghi nhận mã hash cụ thể trong đoạn chat).

#### 1.6
- **Thời gian:** `27/12/2026` *(lượt trao đổi cuối đoạn chat hiện tại)*
- **Người sử dụng:** Dương Quang Minh
- **Công cụ/mô hình:** Gemini
- **Mục đích:** Nắm vững cơ chế lập lịch OpenMP (`static`, `dynamic`, `guided`), vùng găng `critical`, so sánh hai cách cấp phát chunk (offset động bọc `critical` vs mảng 376 phần tử dựng sẵn) và hệ thống lại các hàm song song cốt lõi để phục vụ bảo vệ đồ án.
- **Prompt hoặc tóm tắt prompt:**
  - Hỏi cơ chế `static`, `dynamic`, `guided`.
  - Hỏi đoạn mảng con trỏ 376 phần tử nằm ở đâu trong code, giải thích hai cách lấy con trỏ file trao đổi trong nhóm (của Văn và slide của Việt).
  - Yêu cầu giải thích kỹ `#pragma omp critical` trước và liệt kê các hàm song song chính cần nắm.
- **Kết quả:** Hiểu rõ sự khác nhau giữa `static`/`dynamic`/`guided`, phân biệt `critical` vs `atomic` vs `omp_lock_t`, xác nhận các file `Van_prototype` đã gửi không có mảng 376 phần tử dựng sẵn mà dùng `next_offset` + `CHUNK_SIZE` (`4 MB`) trong `critical(chunk_alloc)`/`critical(w_chunk)`, và có bảng tra cứu nhanh các hàm/directive song song chính.
- **Phần đã sử dụng:** Kiến thức phục vụ viết mục Mapping/Đồng bộ trong báo cáo, làm slide và chuẩn bị trả lời câu hỏi bảo vệ (hiểu rõ từng dòng mã đang dùng).
- **Chỉnh sửa của nhóm:** Giữ nguyên hướng phân chia thống nhất theo slide nhóm khi hoàn thiện báo cáo và phần giải thích kiến trúc.
- **Kiểm chứng:** Đối chiếu trực tiếp với `prog1_omp.c`, `prog1_omp_shard.c`, `prog2_timewindow.c` và số đo `REPEATS=5` (`static` trên `event`: `0.3705s`, `IQR = 0.0008s`; `dynamic,1` trên `top-10`/`bottom-10`: `0.3846s`/`0.3978s`, `IQR = 0.037–0.042s`). Lệnh `grep` kiểm tra mảng 376 phần tử trong `src/` chưa được chạy xác nhận trong đoạn chat.
- **Commit/issue liên quan:** Không có.

---

### 2. Nguyễn Anh Văn (`20237404`)

#### 2.1
- **Thời gian:** *(điền ngày)*
- **Người sử dụng:** Nguyễn Anh Văn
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

#### 2.2
- **Thời gian:** *(điền ngày)*
- **Người sử dụng:** Nguyễn Anh Văn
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
