# ĐÓNG GÓP THÀNH VIÊN (`CONTRIBUTIONS.md`)

**Học phần:** Tính toán song song (MI4364) -- Học kỳ 2026.1  
**Đề tài:** Phân tích và thống kê log hệ thống HDFS bằng OpenMP  
**Giảng viên hướng dẫn:** TS. Vũ Thành Nam  
**Thành viên nhóm:** Dương Quang Minh (`20237362`), Nguyễn Anh Văn (`20237404`), Nguyễn Văn Việt (`20237407`)

---

## Ghi chú về cách phối hợp nhóm

Do chưa có nhiều kinh nghiệm làm việc nhóm với Git và GitHub nên việc quản lý mã nguồn và ghi nhận các thay đổi bằng commit chưa được thực hiện đều đặn ngay từ đầu, mà chủ yếu được bổ sung vào giai đoạn cuối. Trong quá trình thực hiện, mỗi thành viên chủ động phát triển và kiểm tra phần việc của mình trên máy cá nhân. Sau đó, nhóm trao đổi trực tiếp để thống nhất phạm vi công việc, rà soát thiết kế và đối chiếu kết quả giữa các phần. Các thành viên cũng kiểm tra chương trình theo cùng một kịch bản để phát hiện và xử lý những sai lệch trước khi tổng hợp. Cả ba thành viên cùng tham gia hoàn thiện và chịu trách nhiệm đối với sản phẩm cuối cùng.

---

## Bảng phân công và đánh giá đóng góp

**Quy ước mức độ tham gia:**
- 🔵 **Chính:** Phụ trách chính công việc, trực tiếp triển khai và tổng hợp kết quả.
- ⚪ **Phối hợp:** Cùng trao đổi, kiểm tra, phản biện và hỗ trợ rà soát công việc.
- 🟢 **Làm chung:** Cả ba thành viên cùng tham gia thực hiện với mức độ tương đương.

| STT | Hạng mục | Chi tiết | Dương Quang Minh (`20237362`) | Nguyễn Anh Văn (`20237404`) | Nguyễn Văn Việt (`20237407`) |
|---:|---|---|:---:|:---:|:---:|
| **1** | Khảo sát | Phân tích yêu cầu đề bài và đối chiếu các trường dữ liệu cần thống kê | 🟢 **Làm chung** | 🟢 **Làm chung** | 🟢 **Làm chung** |
| **2** | Khảo sát | Khảo sát cấu trúc tệp log và kiểm tra các đặc điểm dữ liệu bất thường | 🟢 **Làm chung** | 🟢 **Làm chung** | 🟢 **Làm chung** |
| **3** | Khảo sát | Họp nhóm thống nhất phạm vi bài toán và các tiêu chí đánh giá | 🟢 **Làm chung** | 🟢 **Làm chung** | 🟢 **Làm chung** |
| **4** | Thiết kế | Thiết kế kiến trúc xử lý song song theo quy trình PCAM và luồng xử lý tổng thể | ⚪ Phối hợp | ⚪ Phối hợp | 🔵 **Chính** |
| **5** | Thiết kế | Thiết kế cấu trúc dữ liệu cục bộ, cơ chế gộp kết quả và xử lý giới hạn bộ nhớ | ⚪ Phối hợp | 🔵 **Chính** | ⚪ Phối hợp |
| **6** | Thiết kế | Thiết kế phương án song song cho bài toán chung A1 và tiêu chí so sánh các chiến lược lập lịch | 🔵 **Chính** | ⚪ Phối hợp | ⚪ Phối hợp |
| **7** | Cài đặt & kiểm thử | Cài đặt và kiểm thử bài toán chung A1 (tích vô hướng hai vector) | 🔵 **Chính** | ⚪ Phối hợp | ⚪ Phối hợp |
| **8** | Cài đặt & kiểm thử | Cài đặt bộ đọc dữ liệu, bộ phân tích dòng log và lõi song song OpenMP cho bài A2 | ⚪ Phối hợp | ⚪ Phối hợp | 🔵 **Chính** |
| **9** | Cài đặt & kiểm thử | Cài đặt tổng hợp thống kê, lọc Top-k, cửa sổ thời gian và kiểm thử đối chiếu kết quả | ⚪ Phối hợp | 🔵 **Chính** | ⚪ Phối hợp |
| **10** | Thực nghiệm & đánh giá | Chạy thực nghiệm đo hiệu năng tập trung trên cùng một máy để đồng nhất môi trường đo | ⚪ Phối hợp | ⚪ Phối hợp | 🔵 **Chính** |
| **11** | Thực nghiệm & đánh giá | Tổng hợp kết quả đo và vẽ các biểu đồ đánh giá hiệu năng | 🔵 **Chính** | ⚪ Phối hợp | ⚪ Phối hợp |
| **12** | Thực nghiệm & đánh giá | Phân tích nút thắt hiệu năng, đánh giá ưu nhược điểm và đề xuất hướng mở rộng | ⚪ Phối hợp | 🔵 **Chính** | ⚪ Phối hợp |
| **13** | Tài liệu & báo cáo | Xây dựng và rà soát slide trình bày | 🟢 **Làm chung** | 🟢 **Làm chung** | 🟢 **Làm chung** |
| **14** | Tài liệu & báo cáo | Soạn thảo, đọc duyệt chéo báo cáo và hoàn thiện tài liệu nộp | 🟢 **Làm chung** | 🟢 **Làm chung** | 🟢 **Làm chung** |
| | | **Đánh giá chung / Mức đóng góp** | **10/10** | **10/10** | **10/10** |
