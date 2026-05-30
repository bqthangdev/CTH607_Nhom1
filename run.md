# Hướng dẫn Biên dịch và Chạy — Join Algorithms trên Hadoop MapReduce

> **Mô hình dữ liệu chung cho tất cả thuật toán (UCI Online Retail II schema):**
> - `customers.csv` : `cust_id,country`
> - `orders.csv`    : `invoice_id,cust_id,stock_code,quantity,price,invoice_date`
> - **Join key**: `cust_id`
> - **Output** (mỗi thuật toán): `invoice_id,cust_id,country,stock_code,quantity,price,invoice_date`

---

## 0. Cấu trúc thư mục & môi trường

### 0.1 Cấu trúc project
```
CTH607_Nhom1/
├── ReduceSideJoin/        # Reduce-side Join — Java source + class/jar sau khi biên dịch
├── BroadcastJoin/         # Broadcast (Replicated) Join
├── SemiJoin/              # Semi-join (2 phase)
├── DataPrep/              # Công cụ chuẩn bị dữ liệu (PrepareOnlineRetail, DataGenerator)
├── data/                  # archive.zip — UCI Online Retail II dataset
├── README.md
├── run.md                 # File này
└── join-mapreduce-guide.md
```

### 0.2 Yêu cầu môi trường

- Hadoop đã cài và đang chạy (pseudo-distributed hoặc cluster)
- `HADOOP_HOME` và `JAVA_HOME` đã được set
- JDK 8 trở lên

```shell
# Kiểm tra Hadoop đang chạy
hdfs dfsadmin -report
yarn node -list

# Set classpath cho biên dịch (chạy 1 lần mỗi phiên)
export HADOOP_CLASSPATH=$(hadoop classpath)
```

### 0.3 Biến tiện ích (tùy chọn)
```shell
# Đặt PROJECT_ROOT để dùng lại trong các lệnh bên dưới
export PROJECT_ROOT=/home/ubuntu/CTH607_Nhom1
```

---

## 1. Sinh dữ liệu kiểm thử

### 1.1 Biên dịch DataGenerator (không cần Hadoop)
```shell
cd $PROJECT_ROOT/DataPrep
javac DataGenerator.java
```

### 1.2 Sinh dữ liệu ở nhiều mức để so sánh
```shell
cd $PROJECT_ROOT/DataPrep

# Mức nhỏ: 1K customers, 10K orders  (schema: cust_id,country / invoice_id,cust_id,...)
java DataGenerator 1000 10000 $PROJECT_ROOT/data/small

# Mức trung: 10K customers, 100K orders
java DataGenerator 10000 100000 $PROJECT_ROOT/data/medium

# Mức lớn: 100K customers, 1M orders
java DataGenerator 100000 1000000 $PROJECT_ROOT/data/large
```

### 1.3 Upload dữ liệu lên HDFS
```shell
hdfs dfs -mkdir -p /join-demo/small/customers /join-demo/small/orders
hdfs dfs -mkdir -p /join-demo/medium/customers /join-demo/medium/orders
hdfs dfs -mkdir -p /join-demo/large/customers /join-demo/large/orders

hdfs dfs -put ./data/small/customers.csv   /join-demo/small/customers/
hdfs dfs -put ./data/small/orders.csv      /join-demo/small/orders/
hdfs dfs -put ./data/medium/customers.csv  /join-demo/medium/customers/
hdfs dfs -put ./data/medium/orders.csv     /join-demo/medium/orders/
hdfs dfs -put ./data/large/customers.csv   /join-demo/large/customers/
hdfs dfs -put ./data/large/orders.csv      /join-demo/large/orders/
```

---

## 2. Nguồn dữ liệu thực tế (tùy chọn)

| Dataset | Mô tả | Link | Join model |
|---------|-------|------|------------|
| **TPC-H dbgen** | Benchmark chuẩn công nghiệp, sinh ở mọi quy mô | http://www.tpc.org/tpch/ | CUSTOMER ⋈ ORDERS |
| **Olist Brazilian E-Commerce** | ~100K customers, ~100K orders | https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce | customers ⋈ orders |
| **UCI Online Retail II** | ~1M giao dịch, ~4K khách hàng (đã có trên HDFS) | https://archive.ics.uci.edu/dataset/502/online+retail+ii | Cần tiền xử lý bên dưới |

---

## 2b. Tiền xử lý UCI Online Retail II

File UCI là 1 file CSV duy nhất. `PrepareOnlineRetail.java` tách nó thành `customers.csv` và `orders.csv` **trên máy local Ubuntu**, sau đó upload lên HDFS.

```shell
# Bước 0: Giải nén dataset (chỉ cần làm 1 lần sau khi clone)
cd $PROJECT_ROOT/data
unzip archive.zip
# Sau khi giải nén sẽ có file online_retail_II.csv (hoặc tên tương tự)

# Bước 1: Biên dịch (trên máy local Ubuntu, không cần Hadoop)
cd $PROJECT_ROOT/DataPrep
javac PrepareOnlineRetail.java

# Bước 2: Chạy tách file
# Thay path thực tế của file UCI sau khi giải nén
java PrepareOnlineRetail $PROJECT_ROOT/data/online_retail_II.csv $PROJECT_ROOT/data/uci

# Output tạo ra:
#   $PROJECT_ROOT/data/uci/customers.csv  (cust_id,country — đã dedup)
#   $PROJECT_ROOT/data/uci/orders.csv     (invoice_id,cust_id,stock_code,quantity,price,invoice_date)

# Bước 3: Upload lên HDFS
hdfs dfs -mkdir -p /join-demo/uci/customers /join-demo/uci/orders
hdfs dfs -put $PROJECT_ROOT/data/uci/customers.csv /join-demo/uci/customers/
hdfs dfs -put $PROJECT_ROOT/data/uci/orders.csv    /join-demo/uci/orders/

# Kiểm tra
hdfs dfs -cat /join-demo/uci/customers/customers.csv | head -5
hdfs dfs -cat /join-demo/uci/orders/orders.csv       | head -5
```

> **Sau bước này**, có thể dùng `/join-demo/uci/customers` và `/join-demo/uci/orders`
> thay cho `/join-demo/large/customers` và `/join-demo/large/orders` trong các lệnh bên dưới.

---

## 3. Reduce-side Join

```shell
cd $PROJECT_ROOT/ReduceSideJoin

# Biên dịch & đóng gói (class và jar tạo ra ngay trong thư mục này)
hadoop com.sun.tools.javac.Main ReduceSideJoin.java
jar cf reduce-side-join.jar ReduceSideJoin*.class

# Xóa output cũ (nếu có)
hdfs dfs -rm -r -f /join-demo/out/reduce-side-large

# Chạy
hadoop jar reduce-side-join.jar ReduceSideJoin \
  /join-demo/large/customers \
  /join-demo/large/orders \
  /join-demo/out/reduce-side-large

# Xem kết quả
hdfs dfs -cat /join-demo/out/reduce-side-large/part-r-00000 | head -20
```

---

## 4. Broadcast (Replicated) Join

```shell
cd $PROJECT_ROOT/BroadcastJoin

# Biên dịch & đóng gói
hadoop com.sun.tools.javac.Main BroadcastJoin.java
jar cf broadcast-join.jar BroadcastJoin*.class

hdfs dfs -rm -r -f /join-demo/out/broadcast-large

# Chạy (arg[0] là đường dẫn đến FILE customers, không phải thư mục)
hadoop jar broadcast-join.jar BroadcastJoin \
  /join-demo/large/customers/customers.csv \
  /join-demo/large/orders \
  /join-demo/out/broadcast-large

hdfs dfs -cat /join-demo/out/broadcast-large/part-m-00000 | head -20
```

---

## 5. Semi-join

```shell
cd $PROJECT_ROOT/SemiJoin

# Biên dịch & đóng gói
hadoop com.sun.tools.javac.Main SemiJoin.java
jar cf semi-join.jar SemiJoin*.class

hdfs dfs -rm -r -f /join-demo/temp/semi-large /join-demo/out/semi-large

# Chạy (4 tham số: customers, orders, temp_dir, output_dir)
hadoop jar semi-join.jar SemiJoin \
  /join-demo/large/customers \
  /join-demo/large/orders \
  /join-demo/temp/semi-large \
  /join-demo/out/semi-large

hdfs dfs -cat /join-demo/out/semi-large/part-r-00000 | head -20
```

---

## 6. Kiểm tra tính đúng đắn (dùng dataset small)

Số dòng output của 3 thuật toán phải bằng nhau:
```shell
SCALE=small
hdfs dfs -cat /join-demo/out/reduce-side-${SCALE}/part-r-00000 | wc -l
hdfs dfs -cat /join-demo/out/broadcast-${SCALE}/part-m-00000 | wc -l
hdfs dfs -cat /join-demo/out/semi-${SCALE}/part-r-00000 | wc -l
```

---

## 7. Tham khảo — WordCount (ví dụ gốc)

```shell
# Biên dịch
hadoop com.sun.tools.javac.Main WordCount.java

# Tạo jar
jar cf wordcount.jar WordCount*.class

# Chạy
bin/hadoop jar wordcount.jar WordCount /input/wordcount /output/wordcount

# Xem output
hdfs dfs -cat /output/wordcount/part-r-00000
```