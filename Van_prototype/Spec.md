# Bản mô tả dự án phân tích log song song

### 1. Đề tài
Phát triển các chương trình thực thi song song để hỗ trợ quá trình phân tích log với các phép toán thống kê. 

Cấu trúc Log :

Timestamp - Level - Event type [Component] 


### 2. Kết quả của đề tài

Đề tài phát triển thuật toán song song sẽ tập trung vào đánh giá hiệu năng khi thực thi song song so với tuần tự

Đầu ra của từng loại song song / tuần tự sẽ đo thời gian và tính toán các chỉ số speed up, efficency. 

* Đo thời gian tổng và theo phạm vi: có thể tách riêng thời gian tính toán, thời gian khởi tạo, I/O.
* Mỗi cấu hình chạy ít nhất 05 lần; tính toán median, độ phân tán với min-max, IQR hoặc độ lệch chuẩn

* Với thuật toán song song, mỗi chỉ số có 1 mảng 2 chiều đánh giá, chiều thứ nhất là tăng cố lượng thread, chiều thứ 2 là tăng dần data


### 3. Các quyết định đã chốt 

Cụ thể tính toán : Trong file hdfs log, mỗi event sẽ đi kèm block id, mỗi event lại thuộc 1 trong 29 dạng event. Bài toán của chúng tôi gồm :
* Chương trình 1: Đếm số lượng event type theo từng block id trong toàn bộ file hoặc 1 khoảng thời gian from - to, Sau đó đưa ra thống kê Top K event type xảy ra nhiều nhất và top K blk_id nhiều sự kiện nhất
* Chương trình 2: Đầu vào là time - wide, output là thống kê từng khoảng thời gian time - wide. Ví dụ 3600 s thì phải thống kê 1 giờ đầu tiên, 1 giờ tiếp theo, 1 giờ sau,... Mỗi giờ sẽ thống kê số lượng sự kiện xảy ra và top K event type xảy ra mỗi giờ



### 4. Mô tả luồng thực thi tuần tự ở chương trình 1

Input : Khoảng thời gian [A, B] (hoặc không có, xét toàn bộ)
Output : Thống kê và in ra file csv

* Khởi tạo mảng lưu lớn
* Luồng đọc từng dòng, với mỗi dòng thực thi:
    
    ** Parse lấy thời gian và giờ, nếu không thuộc khoảng xét thì loại, tiếp tục
    ** Nếu thuộc khoảng  thời gian, parse Eventtype bằng so khớp các mẫu (đặt ra điều kiện phân biệt trong code), tìm đến blk để xác định được blk_id, nếu có trường hợp 2 blk id cùng xuất hiện trở lên thì báo cho tôi
    ** Cộng đếm vào mảng
* Từ mảng cuối cùng thực hiện tính roll up theo hàng và cột
* Đưa ra top K như mô tả


### 5. Mô tả luồng thực thi song song ở chương trình 1

Input : Khoảng thời gian [A, B] (hoặc không có, xét toàn bộ)
Output : Thống kê và in ra file csv

* Xác định con trỏ đầu ở thời điểm A
* Mỗi luồng có 1 mảng local và load một chunk 4 MB của file

* Từng luồng đếm tuần tự

* Ghi kết quả vào file tổng , sau đó tiếp tục load thêm chunk tiếp theo
* Nếu chunk có dòng đầu ngoài phạm vi thì dừng lại không load thêm dữ liệu vì đã quá thời điểm , con trỏ ở file giữ nguyên để các luồng khác cũng dừng lại
