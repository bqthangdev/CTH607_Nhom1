# Dijkstra and MapReduce SSSP Guide (Đề tài 8)

## 1) Mục tiêu tài liệu
Tài liệu này trình bày:
- Dijkstra chuẩn (tuần tự) để đối chiếu lý thuyết.
- Cách mô phỏng tìm đường đi ngắn nhất đơn nguồn (SSSP) theo kiểu lặp trong Hadoop MapReduce.

Ngôn ngữ mã sample: Java (Hadoop MapReduce API).

---

## 2) Lưu ý quan trọng về tính phù hợp
Dijkstra nguyên bản dùng priority queue toàn cục, trong khi MapReduce theo batch job nên không tự nhiên cho cập nhật lặp tinh. Vì vậy trong thực hành Hadoop, cách phổ biến là mô hình lan truyền khoảng cách theo vòng lặp MapReduce cho đến hội tụ.

Điều này phù hợp cho mục tiêu học thuật và minh họa phân tán, nhưng thường tốn nhiều I/O trung gian.

---

## 3) Thuật toán 1: Dijkstra tuần tự (để đối chiếu)

### 3.1 Mã giả
```text
dijkstra(G, source):
  for each vertex v:
    dist[v] = INF
    prev[v] = NIL
  dist[source] = 0

  PQ = priority queue by dist
  insert all vertices into PQ

  while PQ not empty:
    u = extract_min(PQ)
    for each edge (u, v, w):
      alt = dist[u] + w
      if alt < dist[v]:
        dist[v] = alt
        prev[v] = u
        decrease_key(PQ, v, alt)

  return dist, prev
```

### 3.2 Độ phức tạp
- Với binary heap: O((|V| + |E|) log |V|)

---

## 4) Thuật toán 2: SSSP lặp trên MapReduce (phong cách Dijkstra)

## 4.1 Biểu diễn dữ liệu
Mỗi đỉnh có trạng thái:
- vertexId\tdist\tadjacencyList

Ví dụ:
```text
1	0	2:7,3:9,6:14
2	INF	3:10,4:15
3	INF	4:11,6:2
4	INF	5:6
5	INF	
6	INF	5:9
```

Ý nghĩa:
- Đỉnh nguồn có dist = 0.
- Đỉnh khác khởi tạo INF.

### 4.2 Ý tưởng lặp
Mỗi vòng lặp gồm 1 job:
- Mapper:
  - Emit lại bản ghi cấu trúc đỉnh.
  - Nếu dist hiện tại hữu hạn, phát thông điệp cập nhật tới láng giềng: newDist = dist + weight.
- Reducer:
  - Gom tất cả thông điệp của một đỉnh.
  - Lấy dist nhỏ nhất giữa dist cũ và các newDist.
  - Emit trạng thái đỉnh mới.
- Driver:
  - Lặp nhiều vòng cho đến khi không còn cập nhật (hội tụ) hoặc đạt maxIteration.

### 4.3 Mã giả
```text
repeat until converged:
  map(vertex_state):
    emit(vertex_id, STRUCT(vertex_state))
    if dist(vertex_state) != INF:
      for each (nbr, w) in adjacency:
        emit(nbr, DIST(dist(vertex_state) + w))

  reduce(vertex_id, messages):
    current_struct = read STRUCT
    best = current_struct.dist
    for each DIST(x):
      best = min(best, x)

    if best < current_struct.dist:
      mark UPDATED
      current_struct.dist = best

    emit(vertex_id, current_struct)
```

### 4.4 Độ phức tạp (mức trung bình)
Giả sử cần T vòng để hội tụ:
- Mỗi vòng quét gần O(|V| + |E|) bản ghi.
- Tổng tính toán xấp xỉ O(T * (|V| + |E|)).
- Chi phí lớn nhất thực tế thường nằm ở shuffle/sort và I/O đĩa sau mỗi vòng.

---

## 5) Mã sample Java (rút gọn)
Mẫu dưới đây minh họa 1 iteration job. Driver lặp nhiều iteration đến hội tụ.

```java
package org.example.sssp;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class SSSPIterationJob {

    public enum SSSPCounter {
        UPDATED
    }

    public static class SSSPMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            // input format: vertexId\tdist\tadj1:w1,adj2:w2,...
            String[] p = value.toString().split("\\t", -1);
            if (p.length < 3) return;

            String vertex = p[0].trim();
            String distStr = p[1].trim();
            String adjacency = p[2].trim();

            // Emit structure record
            outKey.set(vertex);
            outVal.set("S|" + distStr + "|" + adjacency);
            context.write(outKey, outVal);

            // Emit distance messages
            if (!"INF".equals(distStr)) {
                double dist = Double.parseDouble(distStr);
                if (!adjacency.isEmpty()) {
                    String[] edges = adjacency.split(",");
                    for (String e : edges) {
                        String[] ep = e.split(":");
                        if (ep.length != 2) continue;
                        String nbr = ep[0].trim();
                        double w = Double.parseDouble(ep[1].trim());
                        double newDist = dist + w;
                        outKey.set(nbr);
                        outVal.set("D|" + newDist);
                        context.write(outKey, outVal);
                    }
                }
            }
        }
    }

    public static class SSSPReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outVal = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            double currentDist = Double.POSITIVE_INFINITY;
            String adjacency = "";
            double bestDist = Double.POSITIVE_INFINITY;

            for (Text v : values) {
                String s = v.toString();
                if (s.startsWith("S|")) {
                    String[] sp = s.split("\\|", 3);
                    if (sp.length == 3) {
                        currentDist = "INF".equals(sp[1]) ? Double.POSITIVE_INFINITY : Double.parseDouble(sp[1]);
                        adjacency = sp[2];
                        if (currentDist < bestDist) bestDist = currentDist;
                    }
                } else if (s.startsWith("D|")) {
                    String[] sp = s.split("\\|", 2);
                    if (sp.length == 2) {
                        double d = Double.parseDouble(sp[1]);
                        if (d < bestDist) bestDist = d;
                    }
                }
            }

            if (bestDist < currentDist) {
                context.getCounter(SSSPCounter.UPDATED).increment(1);
            }

            String distOut = Double.isInfinite(bestDist) ? "INF" : String.valueOf(bestDist);
            outVal.set(distOut + "\t" + adjacency);
            context.write(key, outVal);
        }
    }

    public static boolean runOneIteration(Configuration conf, String input, String output) throws Exception {
        Job job = Job.getInstance(conf, "sssp-iteration");
        job.setJarByClass(SSSPIterationJob.class);

        job.setMapperClass(SSSPMapper.class);
        job.setReducerClass(SSSPReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        boolean ok = job.waitForCompletion(true);
        if (!ok) return false;

        Counter c = job.getCounters().findCounter(SSSPCounter.UPDATED);
        return c.getValue() > 0;
    }
}
```

---

## 6) Driver lặp đến hội tụ (mã giả)
```text
iteration = 0
input = /tmp/sssp/in

while iteration < MAX_ITERS:
  output = /tmp/sssp/out_iter_<iteration>
  updated = runOneIteration(input, output)

  if updated == false:
    break

  input = output
  iteration += 1
```

---

## 7) Cách chạy chi tiết trên Hadoop
1. Chuẩn bị dữ liệu khởi tạo (định dạng như mục 4.1)
```bash
mkdir -p input
cat > input/graph_init.txt << 'EOF'
1	0	2:7,3:9,6:14
2	INF	3:10,4:15
3	INF	4:11,6:2
4	INF	5:6
5	INF	
6	INF	5:9
EOF
```

2. Build JAR
```bash
mvn -q -DskipTests clean package
```

3. Nạp lên HDFS
```bash
hdfs dfs -mkdir -p /tmp/sssp/in
hdfs dfs -put -f input/graph_init.txt /tmp/sssp/in/
```

4. Chạy driver lặp
```bash
# Ví dụ lớp driver nhận: <input> <output_base> <max_iters>
hadoop jar target/your-app.jar org.example.sssp.SSSPDriver \
  /tmp/sssp/in /tmp/sssp/out 20
```

5. Xem kết quả iteration cuối
```bash
hdfs dfs -ls /tmp/sssp
hdfs dfs -cat /tmp/sssp/out_iter_*/part-r-00000
```

---

## 8) Điểm cần nêu trong báo cáo
- Dijkstra chuẩn phù hợp môi trường in-memory + priority queue.
- MapReduce SSSP phải lặp nhiều job, mỗi vòng có overhead I/O và shuffle.
- Khi đồ thị lớn, số vòng hội tụ và cấu trúc đồ thị ảnh hưởng mạnh tới runtime.

---

## 9) Checklist demo
- Xác minh output trên đồ thị nhỏ có đáp án chuẩn.
- Giới hạn max iterations để tránh chạy vô hạn khi dữ liệu lỗi.
- Ghi nhận số đỉnh được cập nhật mỗi vòng từ counter UPDATED.
- So sánh runtime khi tăng số cạnh/đỉnh để có biểu đồ cho báo cáo.
