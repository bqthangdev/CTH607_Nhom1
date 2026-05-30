# CTH607_Nhom1 — Thuật toán Join trên Hadoop MapReduce

**Môn học**: CTH607 - Điện toán lưới  
**Nhóm**: 1  
**Đề tài**: Các thuật toán Join và thực thi Reduce-side Join trên Hadoop MapReduce

---

## Tổng quan đề tài

Hiện thực và so sánh hiệu năng **3 thuật toán Join** trên nền tảng Hadoop MapReduce với bộ dữ liệu **UCI Online Retail II** (schema: customers/orders) có quy mô từ 10K đến 1M dòng.

---

## Cấu trúc thư mục

```
CTH607_Nhom1/
├── ReduceSideJoin/           # Reduce-side Join (Repartition Join)
│   └── ReduceSideJoin.java
├── BroadcastJoin/            # Broadcast (Replicated) Join
│   └── BroadcastJoin.java
├── SemiJoin/                 # Semi-join 2 giai đoạn
│   └── SemiJoin.java
├── DataPrep/                 # Công cụ chuẩn bị dữ liệu
│   ├── PrepareOnlineRetail.java  # Tách file UCI trên local
│   └── DataGenerator.java        # Sinh dữ liệu kiểm thử
├── data/
│   └── archive.zip               # UCI Online Retail II dataset
├── README.md
├── run.md                    # Hướng dẫn biên dịch và chạy chi tiết
└── join-mapreduce-guide.md   # Tài liệu mô tả thuật toán
```

> Sau khi biên dịch, các file `.class` và `.jar` sẽ tạo ra ngay trong thư mục của từng thuật toán.

---

## Mô hình dữ liệu

```
customers.csv : cust_id,country                                          (UCI schema)
orders.csv    : invoice_id,cust_id,stock_code,quantity,price,invoice_date  (UCI schema)

Join key: cust_id  →  Inner Join

Output: invoice_id,cust_id,country,stock_code,quantity,price,invoice_date
```

> Dữ liệu được tách từ **UCI Online Retail II** bằng `PrepareOnlineRetail.java`,
> hoặc sinh tổng hợp bằng `DataGenerator.java`.

---

## Các thuật toán được hiện thực

### 1. Reduce-side Join (`ReduceSideJoin.java`)
- Cả hai bảng đi qua Mapper, phát `(cust_id, tagged_record)`
- Hadoop shuffle gom cùng key về một Reducer
- Reducer thực hiện Cartesian product cục bộ
- **Không yêu cầu dữ liệu sort trước**; hoạt động với mọi kích thước

### 2. Broadcast Join (`BroadcastJoin.java`)
- Bảng nhỏ (customers) được phân phối tới mọi Mapper qua Distributed Cache
- Mỗi Mapper nạp customers vào `HashMap` trong `setup()`
- Map-only job: **không có Reducer, không shuffle**
- **Nhanh nhất** khi bảng nhỏ vừa RAM

### 3. Semi-join (`SemiJoin.java`)
- **Giai đoạn 1**: trích xuất danh sách `cust_id` từ customers → key_list
- **Giai đoạn 2**: OrderMapper lọc chỉ lấy orders có cust_id trong key_list → giảm dữ liệu shuffle
- Cần 2 MapReduce job; hữu ích khi tỉ lệ không khớp cao

---

## So sánh nhanh

| Thuật toán | Reducer | Shuffle | Yêu cầu | Tốt nhất khi |
|---|---|---|---|---|
| Reduce-side Join | Có | Cả 2 bảng | Không | Dữ liệu tổng quát, bảng lớn-lớn |
| Broadcast Join | Không | Không | Bảng nhỏ fit RAM | Bảng nhỏ-lớn |
| Semi-join | Có | Chỉ bảng đã lọc | Key list fit RAM | Tỉ lệ khớp thấp |

---

## Chạy nhanh

Xem [run.md](run.md) để biết lệnh biên dịch và chạy chi tiết cho từng thuật toán.

### Deploy lên Ubuntu

```shell
# 1. Clone project
cd /home/ubuntu
git clone <repo_url> CTH607_Nhom1
export PROJECT_ROOT=/home/ubuntu/CTH607_Nhom1

# 2. Giải nén dataset
cd $PROJECT_ROOT/data
unzip archive.zip
```

**Tùy chọn A — Dùng UCI Online Retail II** (tách local rồi upload HDFS):
```shell
# Biên dịch trên local Ubuntu (không cần Hadoop)
cd $PROJECT_ROOT/DataPrep
javac PrepareOnlineRetail.java

# Tách file UCI thành customers.csv + orders.csv
java PrepareOnlineRetail $PROJECT_ROOT/data/online_retail_II.csv $PROJECT_ROOT/data/uci

# Upload lên HDFS
hdfs dfs -mkdir -p /join-demo/uci/customers /join-demo/uci/orders
hdfs dfs -put $PROJECT_ROOT/data/uci/customers.csv /join-demo/uci/customers/
hdfs dfs -put $PROJECT_ROOT/data/uci/orders.csv    /join-demo/uci/orders/
```

**Tùy chọn B — Sinh dữ liệu tổng hợp**:
```shell
cd $PROJECT_ROOT/DataPrep
javac DataGenerator.java
java DataGenerator 100000 1000000 $PROJECT_ROOT/data/large

hdfs dfs -mkdir -p /join-demo/large/customers /join-demo/large/orders
hdfs dfs -put $PROJECT_ROOT/data/large/customers.csv /join-demo/large/customers/
hdfs dfs -put $PROJECT_ROOT/data/large/orders.csv    /join-demo/large/orders/
```

**Chạy Reduce-side Join** (dùng path tương ứng với lựa chọn trên):
```shell
cd $PROJECT_ROOT/ReduceSideJoin
hadoop com.sun.tools.javac.Main ReduceSideJoin.java
jar cf reduce-side-join.jar ReduceSideJoin*.class
hadoop jar reduce-side-join.jar ReduceSideJoin \
  /join-demo/uci/customers /join-demo/uci/orders /join-demo/out/reduce-side
```

---

## Nguồn dữ liệu thực tế

- **TPC-H benchmark**: http://www.tpc.org/tpch/ (sinh ở mọi quy mô, chuẩn công nghiệp)
- **Olist Brazilian E-Commerce**: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
- **UCI Online Retail II**: https://archive.ics.uci.edu/dataset/502/online+retail+ii