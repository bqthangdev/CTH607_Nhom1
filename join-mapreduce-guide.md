# Join Algorithms on Hadoop MapReduce (Đề tài 6)

## 1) Mục tiêu tài liệu
Tài liệu này tập trung vào các thuật toán join thường gặp trong ngữ cảnh Big Data và cách hiện thực bằng Hadoop MapReduce, gồm:
- Reduce-side Join (trọng tâm cài đặt).
- Map-side Join (tham khảo để so sánh).
- Broadcast/Replicated Join (trường hợp một bảng nhỏ).

Ngôn ngữ mã sample: Java (Hadoop MapReduce API).

---

## 2) Mô hình dữ liệu mẫu
Ta có 2 tập dữ liệu CSV:
- users.csv: user_id,name,city
- orders.csv: order_id,user_id,amount

Mục tiêu join theo user_id để tạo bản ghi kết quả:
- order_id,user_id,name,city,amount

Ví dụ đầu vào:

```csv
# users.csv
u1,An,HN
u2,Binh,HCM
u3,Chi,DN
```

```csv
# orders.csv
o101,u1,120.5
o102,u1,85.0
o103,u2,200.0
```

---

## 3) Thuật toán 1: Reduce-side Join

### 3.1 Ý tưởng
- Mapper của mỗi nguồn dữ liệu emit key là user_id.
- Value mang tag nguồn dữ liệu (U cho users, O cho orders).
- Hadoop shuffle/sort gom cùng key về 1 reducer.
- Reducer ghép bản ghi users và orders theo key.

### 3.2 Mã giả
```text
map_users(line):
  user_id, name, city = parse(line)
  emit(user_id, "U|" + name + "|" + city)

map_orders(line):
  order_id, user_id, amount = parse(line)
  emit(user_id, "O|" + order_id + "|" + amount)

reduce(user_id, values):
  user_records = []
  order_records = []

  for v in values:
    if v startsWith "U|":
      user_records.add(v)
    else if v startsWith "O|":
      order_records.add(v)

  for u in user_records:
    for o in order_records:
      emit(joined_record(user_id, u, o))
```

### 3.3 Độ phức tạp (mức trung bình)
- Map: O(|U| + |O|)
- Shuffle/Sort: chi phí lớn, phụ thuộc dữ liệu phát sinh trung gian và partition.
- Reduce: O(sum_k |U_k| * |O_k|)

### 3.4 Mã sample Java (rút gọn nhưng chạy được)
```java
package org.example.join;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class ReduceSideJoinJob {

    public static class UsersMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] p = value.toString().split(",");
            if (p.length != 3) return;
            String userId = p[0].trim();
            String name = p[1].trim();
            String city = p[2].trim();
            outKey.set(userId);
            outVal.set("U|" + name + "|" + city);
            context.write(outKey, outVal);
        }
    }

    public static class OrdersMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] p = value.toString().split(",");
            if (p.length != 3) return;
            String orderId = p[0].trim();
            String userId = p[1].trim();
            String amount = p[2].trim();
            outKey.set(userId);
            outVal.set("O|" + orderId + "|" + amount);
            context.write(outKey, outVal);
        }
    }

    public static class JoinReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outVal = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            List<String> users = new ArrayList<>();
            List<String> orders = new ArrayList<>();

            for (Text v : values) {
                String s = v.toString();
                if (s.startsWith("U|")) {
                    users.add(s.substring(2));
                } else if (s.startsWith("O|")) {
                    orders.add(s.substring(2));
                }
            }

            for (String u : users) {
                String[] up = u.split("\\|");
                if (up.length != 2) continue;
                String name = up[0];
                String city = up[1];

                for (String o : orders) {
                    String[] op = o.split("\\|");
                    if (op.length != 2) continue;
                    String orderId = op[0];
                    String amount = op[1];
                    outVal.set(orderId + "," + key.toString() + "," + name + "," + city + "," + amount);
                    context.write(key, outVal);
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: ReduceSideJoinJob <users_input> <orders_input> <output>");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "reduce-side-join-users-orders");
        job.setJarByClass(ReduceSideJoinJob.class);

        MultipleInputs.addInputPath(job, new Path(args[0]), TextInputFormat.class, UsersMapper.class);
        MultipleInputs.addInputPath(job, new Path(args[1]), TextInputFormat.class, OrdersMapper.class);

        job.setReducerClass(JoinReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileOutputFormat.setOutputPath(job, new Path(args[2]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
```

### 3.5 Cách chạy chi tiết trên Hadoop
Lưu ý: các lệnh dưới đây là mẫu chuẩn CLI Hadoop, bạn cần điều chỉnh đường dẫn theo máy.

1. Chuẩn bị thư mục và dữ liệu
```bash
mkdir -p input
cat > input/users.csv << 'EOF'
u1,An,HN
u2,Binh,HCM
u3,Chi,DN
EOF

cat > input/orders.csv << 'EOF'
o101,u1,120.5
o102,u1,85.0
o103,u2,200.0
EOF
```

2. Build JAR (Maven)
```bash
mvn -q -DskipTests clean package
```

3. Nạp dữ liệu lên HDFS
```bash
hdfs dfs -mkdir -p /tmp/join-demo/users
hdfs dfs -mkdir -p /tmp/join-demo/orders
hdfs dfs -put -f input/users.csv /tmp/join-demo/users/
hdfs dfs -put -f input/orders.csv /tmp/join-demo/orders/
```

4. Chạy job
```bash
hdfs dfs -rm -r -f /tmp/join-demo/out
hadoop jar target/your-app.jar org.example.join.ReduceSideJoinJob \
  /tmp/join-demo/users /tmp/join-demo/orders /tmp/join-demo/out
```

5. Kiểm tra output
```bash
hdfs dfs -cat /tmp/join-demo/out/part-r-00000
```

Kỳ vọng kết quả:
```text
u1 o101,u1,An,HN,120.5
u1 o102,u1,An,HN,85.0
u2 o103,u2,Binh,HCM,200.0
```

---

## 4) Thuật toán 2: Map-side Join (tham khảo)

### 4.1 Khi nào dùng
- Hai tập dữ liệu đã được partition/sort tương thích theo cùng key.
- Mục tiêu giảm chi phí shuffle ở reducer.

### 4.2 Mã giả
```text
map_join(record_from_R_or_S):
  read co-partitioned + sorted splits
  merge-like join directly in mapper
  emit(joined_record)
```

### 4.3 Nhận xét
- Nhanh hơn reduce-side join khi điều kiện tiền xử lý thỏa mãn.
- Khó chuẩn bị dữ liệu hơn trong demo lớp.

---

## 5) Thuật toán 3: Broadcast/Replicated Join (tham khảo)

### 5.1 Khi nào dùng
- Một bảng rất nhỏ (dimension table), bảng còn lại lớn.
- Bảng nhỏ có thể phân phối tới mapper qua Distributed Cache.

### 5.2 Mã giả
```text
setup_mapper():
  load small_table into memory hash map

map(large_record):
  key = join_key(large_record)
  if key in hash map:
    emit(joined_record)
```

### 5.3 Nhận xét
- Tránh được reduce cho thao tác join chính.
- Bị giới hạn bởi kích thước bảng nhỏ và RAM mapper.

---

## 6) So sánh nhanh các thuật toán join
| Thuật toán | Dễ cài đặt | Hiệu năng tổng quát | Yêu cầu dữ liệu đầu vào |
|---|---|---|---|
| Reduce-side Join | Cao | Trung bình đến khá | Không yêu cầu đặc biệt |
| Map-side Join | Trung bình | Cao | Cần sort/partition đồng bộ |
| Broadcast Join | Trung bình | Cao (khi bảng nhỏ thật sự) | Một bảng phải rất nhỏ |

Khi làm đề tài 6 cho môn học, thứ tự triển khai khuyến nghị:
1. Làm chắc Reduce-side Join (bắt buộc).
2. Bổ sung 1 biến thể (Map-side hoặc Broadcast) để tăng chiều sâu so sánh.

---

## 7) Checklist demo thực tế
- Dữ liệu sạch và có cùng kiểu khóa join.
- Có test case không match khóa để chứng minh logic đúng.
- Chạy ít nhất 2 quy mô dữ liệu để có biểu đồ thời gian.
- Thu thập log thời gian job từ ResourceManager/HistoryServer để đưa vào báo cáo.
