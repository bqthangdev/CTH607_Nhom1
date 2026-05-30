import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Thuật toán: Broadcast Join (còn gọi là Replicated Join / Map-only Join)
 *
 * Mô hình dữ liệu (UCI Online Retail II schema):
 *   customers.csv : cust_id,country                                         (bảng NHỏ — broadcast)
 *   orders.csv    : invoice_id,cust_id,stock_code,quantity,price,invoice_date  (bảng LỚN — input)
 *   Output        : invoice_id,cust_id,country,stock_code,quantity,price,invoice_date
 *
 * Ý tưởng:
 *   - Bảng nhỏ (customers) được phân phối tới MỌI mapper qua Distributed Cache
 *   - Mỗi mapper tự nạp customers vào HashMap trong setup()
 *   - Mỗi bản ghi orders được xử lý trong map(): tra cứu HashMap, ghép kết quả
 *   - KHÔNG có Reducer (map-only job) → loại bỏ hoàn toàn chi phí shuffle
 *
 * Dữ liệu: Dùng PrepareOnlineRetail.java (từ UCI file) hoặc DataGenerator.java (sinh tổng hợp)
 * Ưu điểm  : Nhanh nhất khi bảng nhỏ vừa RAM; không shuffle; không reducer
 * Nhược điểm: Bảng nhỏ phải fit vào heap của mapper (thường < vài GB)
 *
 * Điều kiện: customers.csv phải đủ nhỏ để nạp vào bộ nhớ mapper
 *
 * Cách biên dịch và chạy: xem run.md (mục Broadcast Join)
 */
public class BroadcastJoin {

    // -------------------------------------------------------------------------
    // Mapper: Nạp customers từ Distributed Cache, join với từng dòng orders
    // -------------------------------------------------------------------------
    public static class BroadcastMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        // HashMap: cust_id -> country
        private final Map<String, String> customerMap = new HashMap<>();
        private final Text outVal = new Text();

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            // Nạp file customers từ Distributed Cache vào bộ nhớ
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles == null || cacheFiles.length == 0) {
                throw new IOException("[BroadcastJoin] Không tìm thấy file customers trong Distributed Cache.");
            }

            Configuration conf = context.getConfiguration();
            FileSystem fs = FileSystem.get(conf);

            try (BufferedReader br = new BufferedReader(
                    new InputStreamReader(fs.open(new Path(cacheFiles[0].toString()))))) {
                String line;
                while ((line = br.readLine()) != null) {
                    line = line.trim();
                    if (line.isEmpty() || line.startsWith("cust_id")) continue;
                    String[] p = line.split(",", -1);
                    if (p.length < 2) continue;
                    // Lưu: cust_id -> country
                    customerMap.put(p[0].trim(), p[1].trim());
                }
            }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty() || line.startsWith("invoice_id")) return;

            // orders.csv: invoice_id,cust_id,stock_code,quantity,price,invoice_date
            String[] p = line.split(",", -1);
            if (p.length < 6) return;

            String invoiceId  = p[0].trim();
            String custId     = p[1].trim();
            String stockCode  = p[2].trim();
            String quantity   = p[3].trim();
            String price      = p[4].trim();
            String invoiceDate = p[5].trim();

            if (custId.isEmpty()) return;

            // Tra cứu O(1) trong HashMap
            String country = customerMap.get(custId);
            if (country == null) return;  // không tìm thấy → bỏ qua (inner join)

            // Output: invoice_id,cust_id,country,stock_code,quantity,price,invoice_date
            outVal.set(invoiceId + "," + custId + "," + country + ","
                    + stockCode + "," + quantity + "," + price + "," + invoiceDate);
            context.write(NullWritable.get(), outVal);
        }
    }

    // -------------------------------------------------------------------------
    // Main
    // -------------------------------------------------------------------------
    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Cách dùng: BroadcastJoin <customers_hdfs_path> <orders_input> <output>");
            System.err.println("Ví dụ   : hadoop jar broadcast-join.jar BroadcastJoin " +
                               "/join/customers/customers.csv /join/orders /join/out/broadcast");
            System.err.println("LƯU Ý   : <customers_hdfs_path> phải là đường dẫn đến FILE (không phải thư mục).");
            System.err.println("Schema customers: cust_id,country");
            System.err.println("Schema orders   : invoice_id,cust_id,stock_code,quantity,price,invoice_date");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Broadcast (Replicated) Join");
        job.setJarByClass(BroadcastJoin.class);

        job.setMapperClass(BroadcastMapper.class);
        job.setNumReduceTasks(0);   // Map-only: không cần Reducer

        // Thêm customers vào Distributed Cache
        job.addCacheFile(new Path(args[0]).toUri());

        // Input là bảng lớn (orders)
        FileInputFormat.addInputPath(job, new Path(args[1]));
        FileOutputFormat.setOutputPath(job, new Path(args[2]));

        job.setMapOutputKeyClass(NullWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        System.out.println("=================================================");
        System.out.println("BẮT ĐẦU: Broadcast (Replicated) Join");
        System.out.println("  Customers (cache): " + args[0]);
        System.out.println("  Orders (input)   : " + args[1]);
        System.out.println("  Output           : " + args[2]);
        System.out.println("=================================================");

        long startTime = System.currentTimeMillis();
        boolean success = job.waitForCompletion(true);
        long duration = System.currentTimeMillis() - startTime;

        if (success) {
            System.out.println("=================================================");
            System.out.println("KẾT QUẢ: Broadcast Join HOÀN THÀNH");
            System.out.println("Thời gian thực thi: " + (duration / 1000.0) + " giây");
            System.out.println("=================================================");
            System.exit(0);
        } else {
            System.err.println("Job thất bại!");
            System.exit(1);
        }
    }
}
