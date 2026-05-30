# Hướng dẫn Chạy thử trên máy Local (Windows + Docker)

> **Yêu cầu**: Java (bất kỳ phiên bản) + Docker đã cài trên Windows.
> Hadoop MapReduce chạy trong Docker (local mode), không cần cài Hadoop native trên Windows.

---

## Phần 1 — DataGenerator & PrepareOnlineRetail (chạy trực tiếp trên Windows)

Hai công cụ này là **plain Java**, không cần Hadoop. Chạy trực tiếp từ PowerShell.

```powershell
# Từ thư mục gốc project
cd DataPrep

# Biên dịch
javac DataGenerator.java
javac PrepareOnlineRetail.java
```

### Sinh dữ liệu kiểm thử
```powershell
# small: 1K customers, 10K orders
java DataGenerator 1000 10000 ..\data\small

# medium: 10K customers, 100K orders
java DataGenerator 10000 100000 ..\data\medium

# large: 100K customers, 1M orders
java DataGenerator 100000 1000000 ..\data\large
```

### Tách file UCI Online Retail II
```powershell
# Giải nén archive.zip trước
Expand-Archive ..\data\archive.zip -DestinationPath ..\data\

# Tách file UCI (điều chỉnh tên file sau khi giải nén)
java PrepareOnlineRetail ..\data\online_retail_II.csv ..\data\uci

# Output:
#   ..\data\uci\customers.csv   (cust_id,country)
#   ..\data\uci\orders.csv      (invoice_id,cust_id,stock_code,quantity,price,invoice_date)
```

---

## Phần 2 — Thuật toán Hadoop MapReduce (chạy qua Docker)

### Bước 1: Khởi động container Hadoop

```powershell
# Mount toàn bộ project vào /project bên trong container
# Thay đường dẫn thực tế trước dấu :
docker run -it --rm --user root -v "D:\Study\ThS_2025-2027\HTTT_K32-HK3_NH_2025-2026\CTH607_DLL\Source\CTH607_Nhom1:/project" apache/hadoop:3 bash
```

> Lệnh trên tải image `apache/hadoop:3` (lần đầu mất vài phút), sau đó vào shell bên trong container.

---

### Bước 1b: Cài JDK bên trong container

Image `apache/hadoop:3` (CentOS 7) chỉ có JRE — cần cài thêm JDK để có `javac` và `jar`:

```bash
yum install -y java-1.8.0-openjdk-devel
```

Nếu lỗi:
```
sed -i 's/mirrorlist/#mirrorlist/g' /etc/yum.repos.d/CentOS-*.repo
sed -i 's|#baseurl=http://mirror.centos.org|baseurl=http://vault.centos.org|g' /etc/yum.repos.d/CentOS-*.repo
yum install -y java-1.8.0-openjdk-devel
```

> Chỉ cần cài **một lần** cho mỗi lần khởi động container. Sau khi cài, `javac` và `jar` sẽ có trong PATH.

---

### Bước 2: Chuẩn bị dữ liệu bên trong container

#### Tùy chọn A — Dùng dữ liệu UCI từ PrepareOnlineRetail (đã chạy ở Phần 1)

> Yêu cầu: đã chạy `java PrepareOnlineRetail` ở Phần 1, output nằm tại `data\uci\` trong project.

```bash
mkdir -p /tmp/data/uci/customers /tmp/data/uci/orders
cp /project/data/uci/customers.csv /tmp/data/uci/customers/
cp /project/data/uci/orders.csv    /tmp/data/uci/orders/
```

> Các lệnh biên dịch và chạy ở Bước 3 **Tùy chọn A** dùng đường dẫn `/tmp/data/uci/...`.

#### Tùy chọn B — Dùng dữ liệu sinh từ DataGenerator

```bash
cd /project/DataPrep && javac -encoding UTF-8 DataGenerator.java && java DataGenerator 1000 10000 /tmp/data/small
mkdir -p /tmp/data/small/customers /tmp/data/small/orders
cp /tmp/data/small/customers.csv /tmp/data/small/customers/
cp /tmp/data/small/orders.csv    /tmp/data/small/orders/
```

---

### Bước 3: Biên dịch và chạy thuật toán

#### Tùy chọn A — Dữ liệu UCI (từ Bước 2 Tùy chọn A)

##### Reduce-side Join
```bash
cd /project/ReduceSideJoin && javac -encoding UTF-8 -cp $(hadoop classpath) ReduceSideJoin.java && jar cf reduce-side-join.jar ReduceSideJoin*.class
hadoop jar reduce-side-join.jar ReduceSideJoin file:///tmp/data/uci/customers file:///tmp/data/uci/orders file:///tmp/output/reduce-side
cat /tmp/output/reduce-side/part-r-00000 | head -20
```

##### Broadcast Join
```bash
cd /project/BroadcastJoin && javac -encoding UTF-8 -cp $(hadoop classpath) BroadcastJoin.java && jar cf broadcast-join.jar BroadcastJoin*.class
hadoop jar broadcast-join.jar BroadcastJoin file:///tmp/data/uci/customers/customers.csv file:///tmp/data/uci/orders file:///tmp/output/broadcast
cat /tmp/output/broadcast/part-m-00000 | head -20
```

##### Semi-join
```bash
cd /project/SemiJoin && javac -encoding UTF-8 -cp $(hadoop classpath) SemiJoin.java && jar cf semi-join.jar SemiJoin*.class
hadoop jar semi-join.jar SemiJoin file:///tmp/data/uci/customers file:///tmp/data/uci/orders file:///tmp/temp/semi file:///tmp/output/semi
cat /tmp/output/semi/part-r-00000 | head -20
```

#### Tùy chọn B — Dữ liệu sinh (từ Bước 2 Tùy chọn B)

##### Reduce-side Join
```bash
cd /project/ReduceSideJoin && javac -encoding UTF-8 -cp $(hadoop classpath) ReduceSideJoin.java && jar cf reduce-side-join.jar ReduceSideJoin*.class
hadoop jar reduce-side-join.jar ReduceSideJoin file:///tmp/data/small/customers file:///tmp/data/small/orders file:///tmp/output/reduce-side
cat /tmp/output/reduce-side/part-r-00000 | head -20
```

##### Broadcast Join
```bash
cd /project/BroadcastJoin && javac -encoding UTF-8 -cp $(hadoop classpath) BroadcastJoin.java && jar cf broadcast-join.jar BroadcastJoin*.class
hadoop jar broadcast-join.jar BroadcastJoin file:///tmp/data/small/customers/customers.csv file:///tmp/data/small/orders file:///tmp/output/broadcast
cat /tmp/output/broadcast/part-m-00000 | head -20
```

##### Semi-join
```bash
cd /project/SemiJoin && javac -encoding UTF-8 -cp $(hadoop classpath) SemiJoin.java && jar cf semi-join.jar SemiJoin*.class
hadoop jar semi-join.jar SemiJoin file:///tmp/data/small/customers file:///tmp/data/small/orders file:///tmp/temp/semi file:///tmp/output/semi
cat /tmp/output/semi/part-r-00000 | head -20
```

---

### Bước 4: Lưu kết quả ra ngoài (tùy chọn)

Output trong container mất khi thoát. Để giữ lại, copy ra thư mục project (đã mount):

```bash
mkdir -p /project/output
cp -r /tmp/output/reduce-side /project/output/
cp -r /tmp/output/broadcast   /project/output/
cp -r /tmp/output/semi        /project/output/
```

---

## Lưu ý

| Vấn đề | Giải thích |
|--------|-----------|
| `file:///` prefix | Chạy Hadoop **local mode** — đọc/ghi thẳng filesystem, không cần HDFS/YARN |
| `--user root` trong `docker run` | Cần quyền root để cài JDK bằng `yum` |
| Xóa output trước khi chạy lại | `rm -rf /tmp/output/reduce-side` (Hadoop không ghi đè thư mục có sẵn) |
| Java 24 (Windows) vs Java 8 (Docker) | DataPrep chạy với Java 24 trên Windows; MapReduce job chạy với Java 8 bên trong container |
