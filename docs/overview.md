# HDFS_v1 Schema Documentation

Tài liệu này mô tả cấu trúc dữ liệu của tệp log thô `HDFS.log` và các tệp đã qua tiền xử lý trong thư mục `preprocessed/` của bộ dữ liệu **HDFS_v1**.

---

## 1. Raw Log File: `HDFS.log`

Tệp log văn bản thuần túy, mỗi dòng là một bản ghi sự kiện hệ thống (không có dòng tiêu đề cột).

### Định dạng dòng mẫu
```text
<Date> <Time> <Pid> <Level> <Component>: <Content>
```

Ví dụ:
```text
081109 203518 143 INFO dfs.DataNode$DataXceiver: Receiving block blk_-1608999687919862906 src: /10.250.19.102:54106 dest: /10.250.19.102:50010
081109 203518 35 INFO dfs.FSNamesystem: BLOCK* NameSystem.allocateBlock: /mnt/hadoop/mapred/system/job_200811092030_0001/job.jar. blk_-1608999687919862906
```

### Chi tiết các trường
| Trường | Kiểu dữ liệu gợi ý | Mô tả | Ví dụ |
| :--- | :--- | :--- | :--- |
| `Date` | `string` (`YYMMDD`) | Ngày ghi log (6 chữ số) | `081109` |
| `Time` | `string` (`HHmmSS`) | Giờ ghi log (6 chữ số) | `203518` |
| `Pid` | `int` | Mã định danh tiến trình / thread trong log | `143`, `35` |
| `Level` | `string` | Mức độ log (`INFO`, `WARN`, `ERROR`, ...) | `INFO` |
| `Component` | `string` | Thành phần / lớp sinh log (kết thúc trước dấu `:`) | `dfs.DataNode$DataXceiver`, `dfs.FSNamesystem` |
| `Content` | `string` | Nội dung chi tiết của sự kiện; thường chứa `BlockId` (`blk_...`), địa chỉ IP/port, đường dẫn, kích thước khối hoặc thông báo lỗi | `Receiving block blk_-1608999687919862906 src: ...` |

---

## 2. Preprocessed Files (`preprocessed/`)

### 2.1. `HDFS.log_templates.csv`
Bảng danh mục ánh xạ giữa mã sự kiện (`EventId`) và khuôn mẫu log (`EventTemplate`) đã chuẩn hóa tham số động thành `[*]`.

- **Cột:** `EventId`, `EventTemplate`
- **Ví dụ:**
  - `E1`: `[*]Adding an already existing block[*]`
  - `E5`: `[*]Receiving block[*]src:[*]dest:[*]`
  - `E22`: `[*]BLOCK* NameSystem[*]allocateBlock:[*]`

| Cột | Kiểu dữ liệu | Mô tả |
| :--- | :--- | :--- |
| `EventId` | `string` | Mã định danh sự kiện (`E1` – `E29`) |
| `EventTemplate` | `string` | Khuôn mẫu thông điệp log với các phần động được thay bằng `[*]` |

---

### 2.2. `anomaly_label.csv`
Bảng nhãn trạng thái bất thường theo từng khối dữ liệu (`BlockId`).

- **Cột:** `BlockId`, `Label`
- **Ví dụ:** `blk_-1608999687919862906,Normal` / `blk_-3544583377289625738,Anomaly`

| Cột | Kiểu dữ liệu | Mô tả |
| :--- | :--- | :--- |
| `BlockId` | `string` | Mã định danh block HDFS (`blk_...`) |
| `Label` | `string` | Nhãn trạng thái của block (`Normal` hoặc `Anomaly`) |

---

### 2.3. `Event_occurrence_matrix.csv`
Bảng ma trận tần suất xuất hiện của từng loại sự kiện (`E1` – `E29`) theo từng `BlockId`.

- **Cột:** `BlockId`, `Label`, `Type`, `E1`, `E2`, ..., `E29`

| Cột | Kiểu dữ liệu | Mô tả |
| :--- | :--- | :--- |
| `BlockId` | `string` | Mã định danh block HDFS (`blk_...`) |
| `Label` | `string` | Kết quả thực thi trace của block (ví dụ: `Success`, `Fail`) |
| `Type` | `string` (nullable) | Loại/phân loại chi tiết (có thể rỗng hoặc chứa giá trị số/nhãn như `21`) |
| `E1` .. `E29` | `int` | Số lần sự kiện `Ei` (tương ứng `HDFS.log_templates.csv`) xuất hiện trong block |

---

### 2.4. `Event_traces.csv`
Bảng lưu chuỗi sự kiện theo thứ tự thời gian, khoảng thời gian giữa các bước và tổng độ trễ cho từng `BlockId`.

- **Cột:** `BlockId`, `Label`, `Type`, `Features`, `TimeInterval`, `Latency`

| Cột | Kiểu dữ liệu | Mô tả |
| :--- | :--- | :--- |
| `BlockId` | `string` | Mã định danh block HDFS (`blk_...`) |
| `Label` | `string` | Kết quả trace của block (ví dụ: `Success`, `Fail`) |
| `Type` | `string` (nullable) | Thông tin phân loại bổ sung (có thể để trống) |
| `Features` | `list<string>` (chuỗi JSON/CSV có ngoặc kép) | Danh sách có thứ tự các `EventId` xảy ra cho block, ví dụ `"[E5,E22,E5,...]"` |
| `TimeInterval` | `list<float>` (chuỗi JSON/CSV có ngoặc kép) | Danh sách khoảng thời gian chênh lệch giữa các sự kiện liên tiếp, ví dụ `"[0.0, 1.0, ...]"` |
| `Latency` | `int` / `float` | Tổng độ trễ / thời gian xử lý của trace (ví dụ `3802`) |

---

### 2.5. `HDFS.npz`
Tệp lưu trữ mảng NumPy nén (`.npz`) chứa các mảng dữ liệu/đặc trưng/nhãn đã đóng gói sẵn cho quy trình xử lý bằng Python/NumPy (cấu trúc key/array bên trong có thể kiểm tra trực tiếp bằng `numpy.load(..., allow_pickle=True).files`).