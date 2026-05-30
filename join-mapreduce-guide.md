# Join Algorithms on Hadoop MapReduce (Đề tài 6)

## 1) Mục tiêu tài liệu
Tài liệu này tập trung vào các thuật toán join thường gặp trong ngữ cảnh Big Data và cách hiện thực bằng Hadoop MapReduce, gồm:
- **Reduce-side Join** (trọng tâm cài đặt — file `ReduceSideJoin.java`).
- **Broadcast/Replicated Join** (một bảng nhỏ — file `BroadcastJoin.java`).
- **Semi-join** (lọc trước khi join — file `SemiJoin.java`).

Ngôn ngữ mã: Java (Hadoop MapReduce API, không dùng Maven).

---

## 2) Mô hình dữ liệu (UCI Online Retail II)
Dự án dùng 2 bảng CSV được tách ra từ bộ dữ liệu **UCI Online Retail II**
bằng `PrepareOnlineRetail.java`:

| File | Schema | Ghi chú |
|---|---|---|
| `customers.csv` | `cust_id,country` | Mỗi khách hàng một dòng (đã dedup) |
| `orders.csv` | `invoice_id,cust_id,stock_code,quantity,price,invoice_date` | Mỗi dòng là một giao dịch |

**Join key**: `cust_id`  
**Kết quả mong đợi**: `invoice_id,cust_id,country,stock_code,quantity,price,invoice_date`

Ví dụ đầu vào:

```csv
# customers.csv
CUST00000001,United Kingdom
CUST00000002,Germany
CUST00000003,France
```

```csv
# orders.csv
536365,CUST00000001,85123A,6,2.55,2010-12-01
536366,CUST00000002,22633,6,3.39,2010-12-01
536367,CUST00000001,84879,32,1.69,2010-12-01
```

---

## 3) Thuật toán 1: Reduce-side Join

### 3.1 Ý tưởng
- Mapper của mỗi nguồn dữ liệu emit key là `cust_id`.
- Value mang **tag** nguồn: `"C|"` cho customers, `"O|"` cho orders.
- Hadoop shuffle/sort gom cùng key về 1 reducer.
- Reducer tách tag, ghép bản ghi customers và orders theo key.

### 3.2 Mã giả
```text
map_customers(line):
  cust_id, country = parse(line)            # 2 trường
  emit(cust_id, "C|" + country)

map_orders(line):
  invoice_id, cust_id, stock_code,
    quantity, price, date = parse(line)     # 6 trường
  emit(cust_id, "O|" + invoice_id + "|" + stock_code
                     + "|" + quantity + "|" + price + "|" + date)

reduce(cust_id, values):
  customers = []   # lưu country
  orders    = []   # lưu invoice_id|stock_code|quantity|price|date

  for v in values:
    if v startsWith "C|" → customers.add(v[2:])
    if v startsWith "O|" → orders.add(v[2:])

  for c in customers:
    country = c
    for o in orders:
      invoice_id, stock_code, quantity, price, date = split(o, "|")
      emit(invoice_id + "," + cust_id + "," + country + ","
           + stock_code + "," + quantity + "," + price + "," + date)
```

### 3.3 Độ phức tạp
- **Map**: $O(|C| + |O|)$ — đọc toàn bộ 2 bảng
- **Shuffle/Sort**: chi phí lớn nhất; tỉ lệ với tổng dữ liệu trung gian
- **Reduce**: $O\!\left(\sum_k |C_k| \cdot |O_k|\right)$ — tích Cartesian theo từng key

### 3.4 Cài đặt thực tế (ReduceSideJoin.java)
Xem file `ReduceSideJoin.java`. Các điểm cài đặt quan trọng:

| Điểm | Chi tiết |
|---|---|
| **MultipleInputs** | Gán `CustomerMapper` cho `customers/`, `OrderMapper` cho `orders/` |
| **Tag** | `CUSTOMER_TAG = "C"`, `ORDER_TAG = "O"`, separator `'\|'` |
| **CustomerMapper** | Đọc 2 trường: `cust_id, country`; emit `(cust_id, "C|country")` |
| **OrderMapper** | Đọc 6 trường; emit `(cust_id, "O|invoice_id|stock_code|quantity|price|date")` |
| **JoinReducer** | Tách theo tag; output: `invoice_id,cust_id,country,stock_code,quantity,price,date` |
| **Timing** | In thời gian chạy job ra stderr |

### 3.5 Cách chạy
```bash
# Biên dịch
hadoop com.sun.tools.javac.Main ReduceSideJoin.java
jar cf reduce-join.jar ReduceSideJoin*.class

# Upload dữ liệu (nếu dùng dataset UCI đã chuẩn bị)
hdfs dfs -mkdir -p /join-demo/customers /join-demo/orders
hdfs dfs -put customers/part-r-00000 /join-demo/customers/
hdfs dfs -put orders/part-m-00000    /join-demo/orders/

# Chạy job
hadoop jar reduce-join.jar ReduceSideJoin \
    /join-demo/customers \
    /join-demo/orders \
    /join-demo/out/reduce-side

# Kiểm tra kết quả
hdfs dfs -cat /join-demo/out/reduce-side/part-r-00000 | head -5
```

---

## 4) Thuật toán 2: Semi-join

### 4.1 Ý tưởng
Semi-join giảm lượng dữ liệu shuffle bằng cách **lọc bảng lớn trước khi join**:
- **Job 1** — Trích xuất tập hợp các `cust_id` duy nhất từ bảng orders (key extraction).
- **Job 2** — Phân phối danh sách key đó qua Distributed Cache; mỗi mapper orders chỉ emit bản ghi có key thuộc tập hợp trên; sau đó thực hiện Reduce-side Join như bình thường.

### 4.2 Mã giả
```text
# Job 1: Key extraction
map_orders(line):
  cust_id = parse_cust_id(line)
  emit(cust_id, NullWritable)

reduce_dedup(cust_id, _):
  emit(cust_id)              # danh sách key_list

# Job 2: Filtered reduce-side join
setup_order_mapper():
  load key_list from Distributed Cache into HashSet validKeys

map_customers(line):
  cust_id, country = parse(line)
  if cust_id in validKeys:
    emit(cust_id, "C|" + country)

map_orders(line):
  invoice_id, cust_id, ... = parse(line)
  if cust_id in validKeys:           # lọc sớm
    emit(cust_id, "O|" + invoice_id + "|" + ...)

reduce(cust_id, values):
  # giống Reduce-side Join
```

### 4.3 Khi nào dùng
- Bảng orders rất lớn nhưng chỉ một **phần nhỏ** cust_id có khớp với customers.
- Muốn giảm chi phí shuffle so với Reduce-side Join thuần túy.
- Bảng customers không quá nhỏ để dùng Broadcast Join.

### 4.4 Cài đặt thực tế (SemiJoin.java)
Xem file `SemiJoin.java`. Các điểm cài đặt quan trọng:

| Điểm | Chi tiết |
|---|---|
| **2 job tuần tự** | `job1.waitForCompletion(true)` trước khi khởi động job2 |
| **Job 1 output** | `setNumReduceTasks(1)` → single file `part-r-00000` |
| **Distributed Cache** | `job2.addCacheFile(tempPath + "/part-r-00000")` |
| **HashSet filter** | `FilteredOrderMapper.setup()` nạp validKeys từ cache |
| **Args** | 4 tham số: `<customers> <orders> <temp_dir> <output_dir>` |

### 4.5 Cách chạy
```bash
hadoop com.sun.tools.javac.Main SemiJoin.java
jar cf semi-join.jar SemiJoin*.class

hadoop jar semi-join.jar SemiJoin \
    /join-demo/customers \
    /join-demo/orders \
    /join-demo/temp/semi \
    /join-demo/out/semi-join

hdfs dfs -cat /join-demo/out/semi-join/part-r-00000 | head -5
```

---

## 5) Thuật toán 3: Broadcast/Replicated Join

### 5.1 Khi nào dùng
- Bảng `customers` đủ nhỏ để nạp vào RAM của mỗi mapper (thường < vài GB).
- Muốn loại bỏ hoàn toàn shuffle và reducer.

### 5.2 Mã giả
```text
setup_mapper():
  # Nạp toàn bộ bảng nhỏ vào HashMap
  for line in customers_from_cache:
    cust_id, country = parse(line)
    customerMap[cust_id] = country

map(orders_record):
  invoice_id, cust_id, stock_code, quantity, price, date = parse(line)
  if cust_id in customerMap:
    country = customerMap[cust_id]     # O(1) lookup
    emit(NullWritable, invoice_id + "," + cust_id + "," + country
                      + "," + stock_code + "," + quantity + "," + price + "," + date)
```

### 5.3 Cài đặt thực tế (BroadcastJoin.java)
Xem file `BroadcastJoin.java`. Các điểm cài đặt quan trọng:

| Điểm | Chi tiết |
|---|---|
| **Map-only** | `setNumReduceTasks(0)` — không có reducer |
| **Distributed Cache** | `job.addCacheFile(new URI(customersFilePath))` |
| **HashMap** | `Map<String, String> customerMap` — cust_id → country |
| **Output key** | `NullWritable` (không có key, chỉ có value) |
| **Lưu ý** | `args[0]` phải là path đến **FILE** (không phải thư mục) |

### 5.4 Cách chạy
```bash
hadoop com.sun.tools.javac.Main BroadcastJoin.java
jar cf broadcast-join.jar BroadcastJoin*.class

# Lưu ý: truyền path đến FILE customers (không phải thư mục)
hadoop jar broadcast-join.jar BroadcastJoin \
    /join-demo/customers/part-r-00000 \
    /join-demo/orders \
    /join-demo/out/broadcast

hdfs dfs -cat /join-demo/out/broadcast/part-m-00000 | head -5
```

---

## 6) So sánh nhanh các thuật toán join

| Thuật toán | File | Shuffle | Reducer | Yêu cầu đặc biệt | Phù hợp khi |
|---|---|---|---|---|---|
| **Reduce-side Join** | `ReduceSideJoin.java` | Cao (toàn bộ dữ liệu) | Có | Không | Trường hợp tổng quát |
| **Broadcast Join** | `BroadcastJoin.java` | Không có | Không | Bảng nhỏ vừa RAM | 1 bảng nhỏ (< vài GB) |
| **Semi-join** | `SemiJoin.java` | Giảm so với Reduce-side | Có | 2 jobs tuần tự | Bảng lớn, tỉ lệ khớp thấp |

**Ghi chú so sánh thực nghiệm**: chạy 3 thuật toán trên cùng dataset (small/medium/large từ `DataGenerator.java` hoặc UCI), ghi lại thời gian từ stderr/ResourceManager và điền vào báo cáo.

---

## 7) Checklist demo thực tế
- [ ] Dữ liệu UCI đã được tách bằng `PrepareOnlineRetail.java` (customers + orders).
- [ ] Có test case không khớp key để chứng minh inner join đúng.
- [ ] Chạy ít nhất 2 quy mô dữ liệu (small/medium hoặc medium/large từ `DataGenerator.java`).
- [ ] Thu thập thời gian job từ stderr (mỗi Java file in thời gian chạy) hoặc ResourceManager.
- [ ] So sánh thời gian 3 thuật toán trên cùng dataset để đưa vào báo cáo.
- [ ] Kiểm tra số dòng output: 3 thuật toán phải cho cùng số lượng dòng.
