# HDFS_v1 Schema Documentation

Tài liệu này mô tả cấu trúc dữ liệu và ý nghĩa các trường của tệp log thô `HDFS.log` và các tệp đã tiền xử lý trong `preprocessed/` của bộ dữ liệu **HDFS_v1**.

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
| Trường | Kiểu dữ liệu | Mô tả | Ví dụ |
| :--- | :--- | :--- | :--- |
| `Date` | `string` (`YYMMDD`) | Ngày ghi log | `081109` |
| `Time` | `string` (`HHmmSS`) | Giờ ghi log | `203518` |
| `Pid` | `int` | Mã định danh tiến trình / thread JVM sinh log | `143`, `35` |
| `Level` | `string` | Mức độ log | `INFO`, `WARN`, `ERROR`, ...|
| `Component` | `string` | Lớp xử lý sinh log (kết thúc trước `:`) | `dfs.DataNode$DataXceiver`, `dfs.FSNamesystem` |
| `Content` | `string` | Nội dung chi tiết của sự kiện; thường chứa `BlockId`, địa chỉ IP:port, đường dẫn, block size, thông báo ngoại lệ | `Receiving block blk_-1608999687919862906 src: ...` |

---

## 2. Giải thích ý nghĩa từng loại `Component`

Trong kiến trúc Hadoop HDFS, các `Component` chia làm 2 nhóm chính: **NameNode** (quản lý metadata, lưu và đồng bộ replicas) và **DataNode** (lưu trữ và truyền nhận block).

| Component | Layer | Vai trò | Event |
| :--- | :--- | :--- | :--- |
| `dfs.FSNamesystem` | **NameNode** | Quản lý toàn bộ metadata của HDFS: ánh xạ tệp tin thành `blockMap`, cấp phát `BlockId` mới, theo dõi trạng thái nhân bản (`neededReplications`, `PendingReplicationMonitor`) và đánh dấu xóa block (`invalidSet`). | `E22`, `E23`, `E24`, `E25`, `E26`, `E27`, `E28`, `E29` |
| `dfs.FSDirectory` | **NameNode** | Quản lý cấu trúc cây thư mục, tên tệp và quyền truy cập trong không gian tên HDFS. | Thao tác metadata thư mục |
| `dfs.DataNode$DataXceiver` | **DataNode** | Luồng xử lý kết nối mạng trên DataNode; tiếp nhận yêu cầu đọc, ghi, sao chép block từ client hoặc từ các DataNode khác. | `E3`, `E4`, `E5`, `E6`, `E7`, `E12`, `E14`, `E16`, `E17` | | `dfs.DataNode$PacketResponder` | **DataNode** | Luồng chạy song song trong quá trình ghi block theo chuỗi (replication pipeline), chuyên nhận gói xác nhận (`ACK`) từ DataNode kế tiếp (`mirror`) và chuyển tiếp ngược lại nút phía trước cho đến khi hoàn tất. | `E8`, `E10`, `E11` |
| `dfs.DataNode$BlockReceiver` | **DataNode** | Bộ tiếp nhận luồng gói tin của một block qua socket, kiểm tra checksum và ghi dữ liệu xuống disk. | `E9`, `E13`, `E14` | | `dfs.DataNode$DataTransfer` | **DataNode** | Luồng nền trên DataNode thực hiện truyền bản sao block sang DataNode khác theo lệnh điều phối nhân bản hoặc cân bằng tải từ NameNode. | `E16`, `E17`, `E18` |
| `dfs.FSDataset` | **DataNode** | Thành phần quản lý lưu trữ vật lý trên hệ thống tệp cục bộ của DataNode: quản lý `volumeMap`, tệp dữ liệu `blk_...` và tệp checksum `.meta`. | `E1`, `E15`, `E19`, `E20`, `E21` |
| `dfs.DataBlockScanner` | **DataNode** | Tiến trình quét nền định kỳ trên DataNode kiểm tra tính toàn vẹn dữ liệu của các block đang lưu trên disk để phát hiện sớm lỗi. | `E2` |
| `dfs.DataNode` | **DataNode** | Lớp điều phối chính quản lý vòng đời tiến trình DataNode, giao tiếp heartbeat và gửi danh sách block về NameNode. | `E18` và log DataNode |

---

## 3. Phân loại 29 loại `EventId`

### 3.1. Phân nhóm theo chức năng vòng đời block
- **Cấp phát & quản lý Metadata (NameNode):** `E22`, `E23`, `E24`, `E25`, `E26`, `E27`, `E28`, `E29`
- **Truyền nhận, ghi & nhân bản dữ liệu (DataNode):** `E3`, `E5`, `E6`, `E9`, `E11`, `E13`, `E15`, `E16`, `E18`, `E19`
- **Kiểm tra toàn vẹn & dọn dẹp vật lý (DataNode):** `E1`, `E2`, `E21`
- **Sự kiện ngoại lệ, ngắt kết nối & lỗi xử lý:** `E4`, `E7`, `E8`, `E10`, `E12`, `E14`, `E17`, `E20`

### 3.2. Bảng chi tiết ý nghĩa và tham số `[*]` của từng `EventId`

> **Lưu ý chung:** Trong `HDFS.log_templates.csv`, khuôn mẫu được trích xuất trên toàn bộ dòng log thô, nên tham số `[*]` **đầu tiên** ở mọi mẫu luôn là `<Date> <Time> <Pid> <Level> <Component>:` và ở một số event của DataNode như `E3`, `E4`, `E12`, `E16`, `E17`, `E18`, nó bao gồm luôn cả `<DataNode_IP:Port>` ngay sau.

| EventId | EventTemplate | Ý nghĩa | Tham số  `[*]` |
| :--- | :--- | :--- | :--- |
| **E1** | `[*]Adding an already existing block[*]` | DataNode phát hiện yêu cầu thêm `BlockId` đã tồn tại sẵn trong bộ quản lý lưu trữ cục bộ (`volumeMap`). | **#1:** Header log<br>**#2:** `BlockId` |
| **E2** | `[*]Verification succeeded for[*]` | `DataBlockScanner` trên DataNode kiểm tra checksum của block trên ổ đĩa thành công, xác nhận dữ liệu toàn vẹn. | **#1:** Header log<br>**#2:** `BlockId` |
| **E3** | `[*]Served block[*]to[*]` | DataNode đã đọc và phục vụ thành công dữ liệu của một block cho máy khách (`client`) hoặc nút yêu cầu. | **#1:** Header log + `<DataNode_IP:Port>` phục vụ<br>**#2:** `BlockId`<br>**#3:** Địa chỉ IP máy nhận (`/<Client_IP>`) |
| **E4** | `[*]Got exception while serving[*]to[*]` | DataNode gặp ngoại lệ mạng, I/O khi đang gửi dữ liệu block cho client. | **#1:** Header log + `<DataNode_IP:Port>`<br>**#2:** `BlockId`<br>**#3:** Địa chỉ IP máy nhận (`/<Client_IP>`) kèm ngoại lệ |
| **E5** | `[*]Receiving block[*]src:[*]dest:[*]` | DataNode bắt đầu tiếp nhận luồng dữ liệu của một block từ nguồn tới đích trong pipeline ghi dữ liệu. | **#1:** Header log<br>**#2:** `BlockId`<br>**#3:** Endpoint nguồn gửi (`/<src_IP>:<port>`)<br>**#4:** Endpoint đích nhận (`/<dest_IP>:<port>`) |
| **E6** | `[*]Received block[*]src:[*]dest:[*]of size[*]` | DataNode đã nhận hoàn tất toàn bộ dữ liệu của block qua kênh `src -> dest` và ghi nhận tổng dung lượng byte nhận được. | **#1:** Header log<br>**#2:** `BlockId`<br>**#3:** Endpoint nguồn (`/<src_IP>:<port>`)<br>**#4:** Endpoint đích (`/<dest_IP>:<port>`)<br>**#5:** Kích thước block tính bằng byte (`int64`) |
| **E7** | `[*]writeBlock[*]received exception[*]` | Thao tác ghi block trong `DataXceiver` gặp ngoại lệ khi nhận gói tin hoặc chuyển tiếp sang nút kế tiếp. | **#1:** Header log<br>**#2:** `BlockId`<br>**#3:** Tên lớp ngoại lệ và thông báo lỗi |
| **E8** | `[*]PacketResponder[*]for block[*]Interrupted[*]` | Luồng `PacketResponder` phụ trách xác nhận gói tin cho block bị ngắt (`InterruptedException`), thường do pipeline bị dừng đột ngột. | **#1:** Header log<br>**#2:** Chỉ số luồng `PacketResponder` (`0`, `1`, `2`...)<br>**#3:** `BlockId`<br>**#4:** Dấu chấm / ký tự kết thúc dòng (`.`) |
| **E9** | `[*]Received block[*]of size[*]from[*]` | DataNode hoàn tất nhận một bản sao block kèm kích thước và IP nút gửi. | **#1:** Header log<br>**#2:** `BlockId`<br>**#3:** Kích thước block tính bằng byte (`int64`)<br>**#4:** Địa chỉ IP nút gửi (`/<src_IP>`) |
| **E10** | `[*]PacketResponder[*]Exception[*]` | Luồng `PacketResponder` gặp ngoại lệ (`EOFException`, `SocketTimeoutException`...) khi chờ hoặc chuyển tiếp gói xác nhận `ACK`. | **#1:** Header log<br>**#2:** Thông tin responder và `BlockId`<br>**#3:** Tên lớp ngoại lệ và chi tiết lỗi |
| **E11** | `[*]PacketResponder[*]for block[*]terminating[*]` | Luồng `PacketResponder` hoàn tất quá trình xác nhận các gói tin của block và kết thúc bình thường. | **#1:** Header log<br>**#2:** Chỉ số luồng `PacketResponder` (`0`, `1`, `2`...)<br>**#3:** `BlockId`<br>**#4:** Khoảng trắng / phần đuôi dòng |
| **E12** | `[*]:Exception writing block[*]to mirror[*]` | DataNode trung gian trong pipeline ghi dữ liệu gặp lỗi khi chuyển tiếp gói tin sang DataNode kế tiếp. | **#1:** Header log + `<DataNode_IP:Port>` đang ghi<br>**#2:** `BlockId`<br>**#3:** Địa chỉ nút mirror kế tiếp (`<Mirror_IP:Port>`) kèm lỗi |
| **E13** | `[*]Receiving empty packet for block[*]` | DataNode nhận được gói tin rỗng  đánh dấu kết thúc luồng dữ liệu hoặc giữ kết nối trong quá trình nhận block. | **#1:** Header log<br>**#2:** `BlockId` |
| **E14** | `[*]Exception in receiveBlock for block[*]` | Quá trình nhận dữ liệu block (`receiveBlock`) gặp lỗi nghiêm trọng (mất kết nối, lỗi ghi đĩa hoặc sai checksum) khiến việc nhận block thất bại. | **#1:** Header log<br>**#2:** `BlockId` kèm tên lớp và thông báo ngoại lệ |
| **E15** | `[*]Changing block file offset of block[*]from[*]to[*]meta file offset to[*]` | `FSDataset` điều chỉnh lại vị trí con trỏ ghi (`offset`) của tệp dữ liệu block và tệp checksum `.meta` trên đĩa cục bộ khi khôi phục/nối tiếp phiên ghi. | **#1:** Header log<br>**#2:** `BlockId`<br>**#3:** Offset cũ của file dữ liệu block (`int64`, byte)<br>**#4:** Offset mới của file dữ liệu block (`int64`, byte)<br>**#5:** Offset mới của file metadata `.meta` (`int64`, byte) |
| **E16** | `[*]:Transmitted block[*]to[*]` | DataNode truyền thành công bản sao của một block sang DataNode đích khác theo lệnh nhân bản hoặc cân bằng dữ liệu. | **#1:** Header log + `<DataNode_IP:Port>` nút gửi<br>**#2:** `BlockId`<br>**#3:** Địa chỉ DataNode đích nhận (`/<Target_IP:Port>`) |
| **E17** | `[*]:Failed to transfer[*]to[*]got[*]` | Quá trình truyền bản sao block từ DataNode nguồn sang DataNode đích thất bại do lỗi mạng hoặc từ chối kết nối. | **#1:** Header log + `<DataNode_IP:Port>` nút gửi<br>**#2:** `BlockId`<br>**#3:** Địa chỉ DataNode đích (`<Target_IP:Port>`)<br>**#4:** Lớp ngoại lệ và nguyên nhân lỗi |
| **E18** | `[*]Starting thread to transfer block[*]to[*]` | DataNode khởi tạo một luồng truyền (`DataTransfer`) để sao chép block sang một hoặc nhiều DataNode đích. | **#1:** Header log (+ `<DataNode_IP:Port>`)<br>**#2:** `BlockId`<br>**#3:** Danh sách DataNode đích (`<Target_IP:Port>`) |
| **E19** | `[*]Reopen Block[*]` | `FSDataset` mở lại một block đang ở trạng thái chưa hoàn tất để tiếp tục ghi bổ sung hoặc khôi phục phiên ghi trước đó. | **#1:** Header log<br>**#2:** `BlockId` |
| **E20** | `[*]Unexpected error trying to delete block[*]BlockInfo not found in volumeMap[*]` | DataNode nhận lệnh xóa block nhưng không tìm thấy thông tin block đó trong `volumeMap` cục bộ (thường do block đã bị xóa trước đó hoặc lệch trạng thái). | **#1:** Header log<br>**#2:** `BlockId`<br>**#3:** Dấu chấm kết thúc câu (`.`) |
| **E21** | `[*]Deleting block[*]file[*]` | DataNode tiến hành xóa tệp dữ liệu vật lý của block và tệp `.meta` đi kèm khỏi đĩa cục bộ. | **#1:** Header log<br>**#2:** `BlockId`<br>**#3:** Đường dẫn cục bộ của file block trên đĩa (`/mnt/hadoop/.../blk_...`) |
| **E22** | `[*]BLOCK* NameSystem[*]allocateBlock:[*]` | NameNode cấp phát một `BlockId` mới cho một tệp tin đang được tạo hoặc ghi thêm trên HDFS. | **#1:** Header log<br>**#2:** Dấu chấm ngăn cách phương thức (`.`)<br>**#3:** Đường dẫn tệp trên HDFS + `BlockId` (`<hdfs_file_path>. <BlockId>`) |
| **E23** | `[*]BLOCK* NameSystem[*]delete:[*]is added to invalidSet of[*]` | NameNode đánh dấu một block không còn hợp lệ (chứa block bị xóa hoặc dư bản sao) và đưa vào hàng đợi chờ xóa (`invalidSet`) của DataNode. | **#1:** Header log<br>**#2:** Dấu chấm ngăn cách (`.`)<br>**#3:** `BlockId`<br>**#4:** Địa chỉ DataNode đang giữ block bị đánh dấu xóa (`<DataNode_IP:Port>`) |
| **E24** | `[*]BLOCK* Removing block[*]from neededReplications as it does not belong to any file[*]` | NameNode loại bỏ block khỏi hàng đợi cần nhân bản (`neededReplications`) vì tệp sở hữu block đó đã bị xóa. | **#1:** Header log<br>**#2:** `BlockId`<br>**#3:** Dấu chấm kết thúc câu (`.`) |
| **E25** | `[*]BLOCK* ask[*]to replicate[*]to[*]` | NameNode yêu cầu một DataNode đang giữ bản sao hợp lệ sao chép block đó sang các DataNode khác để duy trì hệ số nhân bản. | **#1:** Header log<br>**#2:** DataNode nguồn được yêu cầu nhân bản (`<Src_DataNode_IP:Port>`)<br>**#3:** `BlockId`<br>**#4:** Chuỗi `datanode(s)` + danh sách DataNode đích |
| **E26** | `[*]BLOCK* NameSystem[*]addStoredBlock: blockMap updated:[*]is added to[*]size[*]` | NameNode nhận báo cáo từ DataNode rằng block đã lưu thành công, từ đó cập nhật ánh xạ vị trí lưu trữ trong `blockMap`. | **#1:** Header log<br>**#2:** Dấu chấm ngăn cách (`.`)<br>**#3:** Địa chỉ DataNode vừa lưu block (`<DataNode_IP:Port>`)<br>**#4:** `BlockId`<br>**#5:** Kích thước block tính bằng byte (`int64`) |
| **E27** | `[*]BLOCK* NameSystem[*]addStoredBlock: Redundant addStoredBlock request received for[*]on[*]size[*]` | NameNode nhận được thông báo trùng lặp từ một DataNode đã được nhận block đó từ trước. | **#1:** Header log<br>**#2:** Dấu chấm ngăn cách (`.`)<br>**#3:** `BlockId`<br>**#4:** Địa chỉ DataNode gửi báo cáo trùng (`<DataNode_IP:Port>`)<br>**#5:** Kích thước block tính bằng byte (`int64`) |
| **E28** | `[*]BLOCK* NameSystem[*]addStoredBlock: addStoredBlock request received for[*]on[*]size[*]But it does not belong to any file[*]` | NameNode nhận báo cáo lưu trữ block từ DataNode nhưng `BlockId` này không còn thuộc về bất kỳ tệp nào trong `blocksMap`. | **#1:** Header log<br>**#2:** Dấu chấm ngăn cách (`.`)<br>**#3:** `BlockId`<br>**#4:** Địa chỉ DataNode gửi báo cáo (`<DataNode_IP:Port>`)<br>**#5:** Kích thước block tính bằng byte (`int64`)<br>**#6:** Dấu chấm kết thúc câu (`.`) |
| **E29** | `[*]PendingReplicationMonitor timed out block[*]` | Bộ giám sát nhân bản trên NameNode phát hiện quá thời gian chờ nhưng thao tác nhân bản block vẫn chưa hoàn tất, đưa block quay lại hàng đợi để lên lịch nhân bản lại. | **#1:** Header log<br>**#2:** `BlockId` |

---

## 4. Các files đã được tiền xử lý

### 4.1. `HDFS.log_templates.csv`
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

### 4.2. `anomaly_label.csv`
Bảng nhãn trạng thái bất thường theo từng khối dữ liệu (`BlockId`).

- **Cột:** `BlockId`, `Label`
- **Ví dụ:** `blk_-1608999687919862906,Normal` / `blk_-3544583377289625738,Anomaly`

| Cột | Kiểu dữ liệu | Mô tả |
| :--- | :--- | :--- |
| `BlockId` | `string` | Mã định danh block HDFS (`blk_...`) |
| `Label` | `string` | Nhãn trạng thái của block (`Normal`, `Anomaly`) |

---

### 4.3. `Event_occurrence_matrix.csv`
Bảng ma trận tần suất xuất hiện của từng loại sự kiện (`E1` – `E29`) theo từng `BlockId`.

- **Cột:** `BlockId`, `Label`, `Type`, `E1`, `E2`, ..., `E29`

| Cột | Kiểu dữ liệu | Mô tả |
| :--- | :--- | :--- |
| `BlockId` | `string` | Mã định danh block HDFS (`blk_...`) |
| `Label` | `string` | Kết quả thực thi trace của block (`Success`, `Fail`) |
| `Type` | `string` (nullable) | Mã lỗi, có thể trống nếu `Label = Success` |
| `E1` .. `E29` | `int` | Số lần sự kiện `Ei` xuất hiện trong suốt vòng đời của block |

---

### 4.4. `Event_traces.csv`
Bảng lưu chuỗi sự kiện theo thứ tự thời gian, khoảng thời gian giữa các bước và tổng độ trễ cho từng `BlockId`.

- **Cột:** `BlockId`, `Label`, `Type`, `Features`, `TimeInterval`, `Latency`

| Cột | Kiểu dữ liệu | Mô tả |
| :--- | :--- | :--- |
| `BlockId` | `string` | Mã định danh block HDFS (`blk_...`) |
| `Label` | `string` | Kết quả trace của block (`Success`, `Fail`) |
| `Type` | `string` (nullable) | Mã lỗi, có thể trống nếu `Label = Success` |
| `Features` | `list<string>` | Danh sách có thứ tự các `EventId` xảy ra cho block, VD: `"[E5,E22,E5,...]"` |
| `TimeInterval` | `list<float>` | Danh sách khoảng thời gian chênh lệch giữa các sự kiện liên tiếp, VD: `"[0.0, 1.0, ...]"` |
| `Latency` | `int` | Tổng thời gian xử lý của trace |

---