# CHƯƠNG 3. GIẢI THUẬT JOIN TRÊN HADOOP MAPREDUCE

## 3.1 Tổng quan Hadoop và MapReduce

### 3.1.1 Hadoop

Apache Hadoop là một framework mã nguồn mở được thiết kế để lưu trữ và xử lý tập dữ liệu lớn (Big Data) trên các cụm máy tính phân tán. Hadoop được xây dựng dựa trên nguyên tắc đưa tính toán đến nơi lưu trữ dữ liệu, thay vì di chuyển dữ liệu lớn qua mạng.

Hadoop gồm hai thành phần chính:

**HDFS (Hadoop Distributed File System)** là hệ thống file phân tán, chia dữ liệu thành các block (mặc định 128 MB) và lưu trữ nhân bản trên nhiều DataNode để đảm bảo khả năng chịu lỗi. NameNode đóng vai trò quản lý metadata và chỉ dẫn vị trí các block; DataNode thực hiện lưu trữ và phục vụ dữ liệu thực tế.

**YARN (Yet Another Resource Negotiator)** là tầng quản lý tài nguyên và lập lịch công việc. ResourceManager phân bổ tài nguyên trên toàn cluster; NodeManager trên mỗi node giám sát container và báo cáo về ResourceManager. ApplicationMaster thương lượng tài nguyên và điều phối các task của từng job.

### 3.1.2 Mô hình lập trình MapReduce

MapReduce là mô hình lập trình song song cho phép xử lý tập dữ liệu lớn trên cluster. Một MapReduce job được chia thành ba giai đoạn chính:

- **Map**: mỗi Mapper nhận một phần dữ liệu đầu vào (input split) và phát ra các cặp `(key, value)` trung gian.
- **Shuffle & Sort**: framework tự động gom tất cả giá trị cùng key từ các Mapper về một Reducer, đồng thời sắp xếp theo key.
- **Reduce**: mỗi Reducer nhận danh sách các giá trị cùng key và xử lý để tạo ra kết quả cuối.

---

## 3.2 Ý tưởng Reduce-side Join

Reduce-side Join (còn gọi là Repartition Join) là phương pháp thực hiện phép nối (join) hai bảng dữ liệu lớn trong môi trường Hadoop MapReduce, khai thác cơ chế shuffle để tập hợp các bản ghi có cùng khóa join về cùng một Reducer.

**Ý tưởng cốt lõi**: cả hai bảng đều được đọc bởi Mapper, mỗi bản ghi được gán nhãn (tag) để phân biệt nguồn gốc và phát ra với khóa join là key. Cơ chế shuffle của Hadoop đảm bảo mọi bản ghi có cùng khóa join — dù thuộc bảng nào — đều được chuyển về cùng một Reducer. Tại đây, Reducer thực hiện phép nối cục bộ.

Trong đồ án này, hai bảng được sử dụng là:
- **customers**: `cust_id, country`
- **orders**: `invoice_id, cust_id, stock_code, quantity, price, invoice_date`

Khóa join là `cust_id`. Kết quả đầu ra: `invoice_id, cust_id, country, stock_code, quantity, price, invoice_date`.

---

## 3.3 Ví dụ Reduce-side Join

Xét ví dụ đơn giản với dữ liệu sau:

**customers.csv**
```
CUST00000001,United Kingdom
CUST00000002,Germany
```

**orders.csv**
```
INV0000000001,CUST00000001,SKU001,5,2.50,2010-12-01
INV0000000002,CUST00000001,SKU002,3,4.00,2010-12-01
INV0000000003,CUST00000002,SKU003,2,1.75,2010-12-02
```

**Sau giai đoạn Map**, các cặp key-value trung gian được phát ra:

| Key (cust_id) | Value (tagged record) |
|---|---|
| CUST00000001 | C\|United Kingdom |
| CUST00000002 | C\|Germany |
| CUST00000001 | O\|INV0000000001\|SKU001\|5\|2.50\|2010-12-01 |
| CUST00000001 | O\|INV0000000002\|SKU002\|3\|4.00\|2010-12-01 |
| CUST00000002 | O\|INV0000000003\|SKU003\|2\|1.75\|2010-12-02 |

---

## 3.4 Giai đoạn Shuffle

Sau khi các Mapper hoàn thành, Hadoop framework thực hiện giai đoạn Shuffle & Sort:

1. **Partition**: mỗi cặp key-value trung gian được gán vào một partition (tương ứng một Reducer) theo hàm băm của key.
2. **Spill & Sort**: dữ liệu được sắp xếp theo key trong bộ đệm của Mapper. Khi bộ đệm đầy, dữ liệu được ghi xuống đĩa (spill).
3. **Merge**: các file spill được hợp nhất và gửi đến Reducer tương ứng.
4. **Sort phía Reducer**: Reducer nhận các đoạn dữ liệu từ nhiều Mapper và thực hiện sắp xếp lần cuối (merge-sort) theo key.

Kết quả cuối của giai đoạn này: mỗi Reducer nhận được một danh sách các giá trị đã được gom nhóm theo key, trong đó mỗi nhóm chứa tất cả các bản ghi có cùng `cust_id` từ cả hai bảng.

---

## 3.5 Reducer xử lý

Tại mỗi Reducer, với mỗi `cust_id`, danh sách giá trị nhận được gồm lẫn lộn bản ghi từ customers (tag `C|`) và orders (tag `O|`). Reducer thực hiện theo các bước:

1. **Tách nhóm**: duyệt qua danh sách giá trị, phân loại bản ghi customers (có tiền tố `C|`) và orders (có tiền tố `O|`) vào hai danh sách riêng.
2. **Nối cục bộ**: với mỗi bản ghi order, tra cứu thông tin customer tương ứng (mỗi `cust_id` chỉ có một bản ghi customer duy nhất — tra cứu 1-1).
3. **Phát kết quả**: ghép thông tin từ cả hai nguồn và ghi ra file output.

Với ví dụ trên, Reducer cho key `CUST00000001` phát ra:
```
INV0000000001,CUST00000001,United Kingdom,SKU001,5,2.50,2010-12-01
INV0000000002,CUST00000001,United Kingdom,SKU002,3,4.00,2010-12-01
```

---

## 3.6 Mã giả thuật toán MapReduce

```
// CustomerMapper: đọc bảng customers
map(key, line):
    parts = split(line, ',')
    cust_id = parts[0]
    country = parts[1]
    emit(cust_id, "C|" + country)

// OrderMapper: đọc bảng orders
map(key, line):
    parts = split(line, ',')
    cust_id = parts[1]
    payload = parts[0] + "|" + parts[2] + "|" + parts[3] + "|" + parts[4] + "|" + parts[5]
    emit(cust_id, "O|" + payload)

// JoinReducer
reduce(cust_id, values[]):
    customerInfo = null
    orderList = []

    for v in values:
        if v.startsWith("C|"):
            customerInfo = v.substring(2)   // "country"
        else:
            orderList.add(v.substring(2))   // "invoice_id|stock_code|quantity|price|date"

    if customerInfo == null: return         // không có customer tương ứng

    for order in orderList:
        parts = split(order, '|')
        emit(parts[0] + "," + cust_id + "," + customerInfo + "," +
             parts[1] + "," + parts[2] + "," + parts[3] + "," + parts[4])
```

**Cấu hình job**:
```java
MultipleInputs.addInputPath(job, customersPath, TextInputFormat.class, CustomerMapper.class);
MultipleInputs.addInputPath(job, ordersPath,    TextInputFormat.class, OrderMapper.class);
job.setReducerClass(JoinReducer.class);
```

---

## 3.7 Ưu điểm Reduce-side Join

- **Không yêu cầu tiền xử lý**: cả hai bảng không cần sort hay index trước khi chạy job.
- **Tổng quát**: hoạt động với mọi kích thước dữ liệu, kể cả khi cả hai bảng đều rất lớn.
- **Dễ triển khai**: sử dụng API MapReduce chuẩn (`MultipleInputs`), không cần thư viện đặc biệt.
- **Khả năng mở rộng tự nhiên**: tăng số Reducer để xử lý song song nhiều nhóm key hơn.

---

## 3.8 Nhược điểm

- **Chi phí mạng cao**: toàn bộ dữ liệu của hai bảng đều phải qua giai đoạn shuffle, tốn băng thông mạng và I/O đĩa lớn.
- **Nhạy với data skew**: nếu một số `cust_id` có rất nhiều orders (hot key), Reducer xử lý key đó trở thành nút thắt cổ chai, làm chậm toàn bộ job.
- **Phụ thuộc Shuffle**: hiệu năng phụ thuộc nhiều vào số lượng Map task và cách phân chia input split, hơn là vào logic xử lý.
- **Không tối ưu cho bảng nhỏ-lớn**: khi một bảng rất nhỏ (như `customers`), việc shuffle toàn bộ cả hai bảng là lãng phí — trong trường hợp đó Broadcast Join hiệu quả hơn.

---

# CHƯƠNG 4. THỰC NGHIỆM

## 4.1 Môi trường thực nghiệm

Thực nghiệm được thực hiện trên môi trường Hadoop cluster với các thông số sau:

| Thành phần | Thông số |
|---|---|
| Hệ điều hành | Ubuntu (mỗi node) |
| Phiên bản Hadoop | 3.1.2 |
| Phiên bản Java | OpenJDK 8 (`openjdk-8-jdk`) |
| CPU mỗi node | 2 core |
| RAM mỗi node | 8 GB |
| Ổ cứng mỗi node | 40 GB |

---

## 4.2 Mô hình cluster

Cluster gồm 4 máy Ubuntu, được cấu hình theo mô hình sau:

| Node | Vai trò |
|---|---|
| `namenode` | NameNode + ResourceManager + DataNode |
| `node1` | DataNode + NodeManager |
| `node2` | DataNode + NodeManager |
| `node3` | DataNode + NodeManager |

> `namenode` được thêm vào file `workers` nên đồng thời đóng vai trò DataNode, tổng cộng cluster có **4 DataNode**.

---

## 4.3 Bộ dữ liệu thực nghiệm

Thực nghiệm sử dụng bộ dữ liệu **UCI Online Retail II** — bộ dữ liệu giao dịch bán lẻ thực tế của một công ty thương mại điện tử tại Anh, được thu thập trong giai đoạn 2009–2011.

| Thuộc tính | Thông tin |
|---|---|
| Nguồn | UCI Machine Learning Repository |
| Link | https://archive.ics.uci.edu/dataset/502/online+retail+ii |
| Kích thước thô | ~1 triệu dòng giao dịch |

**Schema sau tiền xử lý** (bởi `DataPrep/PrepareOnlineRetail.java`):

| Bảng | Cột | Số dòng (ước tính) |
|---|---|---|
| `customers.csv` | `cust_id, country` | ~4.300 khách hàng (đã dedup) |
| `orders.csv` | `invoice_id, cust_id, stock_code, quantity, price, invoice_date` | ~800.000 đơn hàng (lọc quantity > 0) |

Khóa join: `cust_id`. Phép join là **inner join** giữa hai bảng.

---

## 4.4 Kịch bản thực nghiệm

Mục tiêu thực nghiệm là đánh giá ảnh hưởng của tham số **số lượng Map task** đến thời gian thực thi của thuật toán Reduce-side Join.

**Tham số thay đổi**: `mapreduce.job.maps` lần lượt nhận các giá trị: `1, 2, 6, 8, 10, 20, 30`.

> Lưu ý: `mapreduce.job.maps` là gợi ý (hint) cho framework — Hadoop tính số Map task thực tế dựa trên kích thước input split và tham số `mapreduce.input.fileinputformat.split.maxsize`. Số map task thực tế có thể khác giá trị hint.

**Phương pháp đo thời gian**: mỗi cấu hình chạy **3 lần độc lập**, lấy trung bình để giảm nhiễu. Thời gian được đo bằng:

```java
long startTime = System.currentTimeMillis();
boolean success = job.waitForCompletion(true);
long endTime = System.currentTimeMillis();
long elapsed = endTime - startTime; // milliseconds
```

**Chỉ số đánh giá**:
- Thời gian thực thi trung bình (ms)
- Speedup so với cấu hình 1 Map task: $S(p) = T(1) / T(p)$

---

## 4.5 Kết quả thực nghiệm

Bảng 4.1: Thời gian thực thi Reduce-side Join theo số Map task (đơn vị: ms)

| Số Map task | Lần 1 (ms) | Lần 2 (ms) | Lần 3 (ms) | Trung bình (ms) | Speedup |
|:-----------:|:----------:|:----------:|:----------:|:---------------:|:-------:|
| 1  | [L1] | [L2] | [L3] | [TB] | 1,000 |
| 2  | [L1] | [L2] | [L3] | [TB] | [S]   |
| 6  | [L1] | [L2] | [L3] | [TB] | [S]   |
| 8  | [L1] | [L2] | [L3] | [TB] | [S]   |
| 10 | [L1] | [L2] | [L3] | [TB] | [S]   |
| 20 | [L1] | [L2] | [L3] | [TB] | [S]   |
| 30 | [L1] | [L2] | [L3] | [TB] | [S]   |

> **[PLACEHOLDER]** — Điền kết quả thực tế sau khi chạy thực nghiệm.

---

## 4.6 Phân tích scale hệ thống

Phân tích tác động của tham số `mapreduce.job.maps` đến hiệu năng dựa trên kết quả thực nghiệm:

**Lý thuyết**: tăng số Map task giúp chia nhỏ input split, các Mapper xử lý song song nhiều hơn, rút ngắn giai đoạn Map. Tuy nhiên, tổng lượng dữ liệu shuffle không thay đổi — toàn bộ hai bảng vẫn phải được gửi qua mạng đến Reducer. Do đó, với Reduce-side Join, giai đoạn shuffle là nút thắt chính, và speedup khi tăng Map task thường không tuyến tính.

**Công thức Speedup**:

$$S(p) = \frac{T(1)}{T(p)}$$

Trong đó $T(1)$ là thời gian trung bình với 1 Map task, $T(p)$ là thời gian trung bình với $p$ Map task.

**Nhận xét dự kiến**: [Điền nhận xét sau khi có số liệu thực tế.]

---

## 4.7 Biểu đồ thực nghiệm

Biểu đồ đường thể hiện Speedup theo số Map task:

- Trục hoành: số Map task (1, 2, 6, 8, 10, 20, 30)
- Trục tung: Speedup $S(p)$
- Đường tham chiếu $S = 1.0$ (không tăng tốc)

> **[PLACEHOLDER]** — Chèn biểu đồ sau khi có số liệu thực nghiệm.

---

## 4.8 Nhận xét kết quả

> **[PLACEHOLDER]** — Điền nhận xét sau khi có số liệu thực tế. Gợi ý cấu trúc:

- So sánh thời gian thực thi giữa các cấu hình Map task.
- Đánh giá Speedup: tuyến tính, siêu tuyến tính hay dưới tuyến tính?
- Nguyên nhân: giai đoạn nào là nút thắt (Map, Shuffle hay Reduce)?
- Ảnh hưởng của overhead khi tăng quá nhiều Map task (khởi tạo container, context switch).
- Đề xuất cấu hình phù hợp cho cluster 4 node × 2 core.
