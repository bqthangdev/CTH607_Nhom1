import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Thuật toán: Semi-join (Two-phase / Filtered Reduce-side Join)
 *
 * Mô hình dữ liệu (UCI Online Retail II schema):
 *   customers.csv : cust_id,country
 *   orders.csv    : invoice_id,cust_id,stock_code,quantity,price,invoice_date
 *   Output        : invoice_id,cust_id,country,stock_code,quantity,price,invoice_date
 *
 * Ý tưởng (2 giai đoạn):
 *
 *   GIAI ĐOẠN 1 — Trích xuất danh sách khóa từ bảng nhỏ (customers):
 *     - Map: đọc customers.csv, phát (cust_id, _)
 *     - Reduce: xuất danh sách cust_id duy nhất ra file key_list
 *
 *   GIAI ĐOẠN 2 — Join có lọc trước:
 *     - Nạp key_list vào DistributedCache
 *     - OrderMapper: CHỈ phát bản ghi orders có cust_id nằm trong key_list
 *       (lọc tại mapper → giảm dữ liệu shuffle)
 *     - CustomerMapper: phát toàn bộ customers (giống Reduce-side Join)
 *     - JoinReducer: ghép kết quả (tương tự Reduce-side Join)
 *
 * Ưu điểm  : Giảm lượng dữ liệu shuffle so với Reduce-side Join thuần túy;
 *             hữu ích khi tỉ lệ orders không khớp cao
 * Nhược điểm: Cần 2 MapReduce job; overhead của giai đoạn 1; key_list phải fit trong RAM mapper
 *
 * Cách biên dịch và chạy: xem run.md (mục Semi-join)
 */
public class SemiJoin {

    // =========================================================================
    // GIAI ĐOẠN 1: Trích xuất khóa từ customers.csv
    // =========================================================================

    public static class KeyExtractMapper extends Mapper<LongWritable, Text, Text, NullWritable> {
        private final Text outKey = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty() || line.startsWith("cust_id")) return;
            String[] p = line.split(",", 2);
            if (p.length < 1 || p[0].trim().isEmpty()) return;
            outKey.set(p[0].trim());
            context.write(outKey, NullWritable.get());
        }
    }

    public static class KeyExtractReducer extends Reducer<Text, NullWritable, Text, NullWritable> {
        @Override
        protected void reduce(Text key, Iterable<NullWritable> values, Context context)
                throws IOException, InterruptedException {
            // Phát mỗi cust_id duy nhất một lần
            context.write(key, NullWritable.get());
        }
    }

    // =========================================================================
    // GIAI ĐOẠN 2: Join có lọc — CustomerMapper
    // =========================================================================

    public static class FilteredCustomerMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty() || line.startsWith("cust_id")) return;
            String[] p = line.split(",", -1);
            if (p.length < 2) return;
            outKey.set(p[0].trim());
            outVal.set("C|" + p[1].trim());  // "C|country"
            context.write(outKey, outVal);
        }
    }

    // =========================================================================
    // GIAI ĐOẠN 2: Join có lọc — OrderMapper (có lọc theo key_list)
    // =========================================================================

    public static class FilteredOrderMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Set<String> validKeys = new HashSet<>();
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            // Nạp danh sách khóa hợp lệ từ Distributed Cache
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles == null || cacheFiles.length == 0) {
                throw new IOException("[SemiJoin] Không tìm thấy key_list trong Distributed Cache.");
            }

            Configuration conf = context.getConfiguration();
            FileSystem fs = FileSystem.get(conf);

            // Đọc tất cả file part-r-* trong thư mục temp (được truyền qua cache)
            try (BufferedReader br = new BufferedReader(
                    new InputStreamReader(fs.open(new Path(cacheFiles[0].toString()))))) {
                String line;
                while ((line = br.readLine()) != null) {
                    line = line.trim();
                    // Format output của Job 1: "cust_id" (NullWritable → không có tab)
                    if (!line.isEmpty()) {
                        validKeys.add(line);
                    }
                }
            }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty() || line.startsWith("invoice_id")) return;

            String[] p = line.split(",", -1);
            if (p.length < 6) return;

            String custId = p[1].trim();

            // LỌC: chỉ xử lý orders có cust_id hợp lệ
            if (custId.isEmpty() || !validKeys.contains(custId)) return;

            outKey.set(custId);
            outVal.set("O|" + p[0].trim() + "|" + p[2].trim() + "|"   // invoice_id|stock_code
                    + p[3].trim() + "|" + p[4].trim() + "|" + p[5].trim()); // quantity|price|date
            context.write(outKey, outVal);
        }
    }

    // =========================================================================
    // GIAI ĐOẠN 2: JoinReducer (tương tự Reduce-side Join)
    // =========================================================================

    public static class JoinReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outVal = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            List<String> customers = new ArrayList<>();
            List<String> orders    = new ArrayList<>();

            for (Text val : values) {
                String s = val.toString();
                if (s.startsWith("C|")) customers.add(s.substring(2));
                else if (s.startsWith("O|")) orders.add(s.substring(2));
            }

            for (String c : customers) {
                // c = "country"
                String country = c.trim();

                for (String o : orders) {
                    // o = "invoice_id|stock_code|quantity|price|date"
                    String[] op = o.split("\\|", -1);
                    if (op.length < 5) continue;
                    // Output: invoice_id,cust_id,country,stock_code,quantity,price,date
                    outVal.set(op[0] + "," + key + "," + country + ","
                            + op[1] + "," + op[2] + "," + op[3] + "," + op[4]);
                    context.write(key, outVal);
                }
            }
        }
    }

    // =========================================================================
    // Main: Chạy 2 job tuần tự
    // =========================================================================
    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            System.err.println("Cách dùng: SemiJoin <customers_input> <orders_input> <temp_dir> <output_dir>");
            System.err.println("Ví dụ   : hadoop jar semi-join.jar SemiJoin " +
                               "/join/customers /join/orders /join/temp/semi-join /join/out/semi-join");
            System.err.println("LƯU Ý   : <temp_dir> sẽ bị xóa và tạo lại nếu tồn tại.");
            System.exit(2);
        }

        String customersPath = args[0];
        String ordersPath    = args[1];
        String tempPath      = args[2];
        String outputPath    = args[3];

        // ------------------------------------------------------------------
        // JOB 1: Trích xuất danh sách khóa từ customers
        // ------------------------------------------------------------------
        System.out.println("=================================================");
        System.out.println("GIAI ĐOẠN 1: Trích xuất khóa join từ customers");
        System.out.println("=================================================");

        Configuration conf1 = new Configuration();
        Job job1 = Job.getInstance(conf1, "SemiJoin - Phase 1: Key Extraction");
        job1.setJarByClass(SemiJoin.class);
        job1.setMapperClass(KeyExtractMapper.class);
        job1.setReducerClass(KeyExtractReducer.class);
        job1.setNumReduceTasks(1);  // Đảm bảo 1 file output duy nhất: part-r-00000

        job1.setMapOutputKeyClass(Text.class);
        job1.setMapOutputValueClass(NullWritable.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(NullWritable.class);

        FileInputFormat.addInputPath(job1, new Path(customersPath));
        FileOutputFormat.setOutputPath(job1, new Path(tempPath));

        long start1 = System.currentTimeMillis();
        if (!job1.waitForCompletion(true)) {
            System.err.println("Giai đoạn 1 thất bại!");
            System.exit(1);
        }
        long dur1 = System.currentTimeMillis() - start1;
        System.out.println("Giai đoạn 1 hoàn thành trong " + (dur1 / 1000.0) + " giây");

        // ------------------------------------------------------------------
        // JOB 2: Join có lọc sử dụng key_list từ giai đoạn 1
        // ------------------------------------------------------------------
        System.out.println("=================================================");
        System.out.println("GIAI ĐOẠN 2: Filtered Reduce-side Join");
        System.out.println("=================================================");

        Configuration conf2 = new Configuration();
        Job job2 = Job.getInstance(conf2, "SemiJoin - Phase 2: Filtered Join");
        job2.setJarByClass(SemiJoin.class);

        // Thêm key_list (output của Job 1) vào Distributed Cache
        Path keyListPath = new Path(tempPath + "/part-r-00000");
        job2.addCacheFile(keyListPath.toUri());

        MultipleInputs.addInputPath(job2, new Path(customersPath),
                TextInputFormat.class, FilteredCustomerMapper.class);
        MultipleInputs.addInputPath(job2, new Path(ordersPath),
                TextInputFormat.class, FilteredOrderMapper.class);

        job2.setReducerClass(JoinReducer.class);
        job2.setMapOutputKeyClass(Text.class);
        job2.setMapOutputValueClass(Text.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);

        FileOutputFormat.setOutputPath(job2, new Path(outputPath));

        long start2 = System.currentTimeMillis();
        boolean success = job2.waitForCompletion(true);
        long dur2 = System.currentTimeMillis() - start2;
        long total = dur1 + dur2;

        if (success) {
            System.out.println("=================================================");
            System.out.println("KẾT QUẢ: Semi-join HOÀN THÀNH");
            System.out.println("  Giai đoạn 1 (trích xuất khóa): " + (dur1 / 1000.0) + " giây");
            System.out.println("  Giai đoạn 2 (filtered join)  : " + (dur2 / 1000.0) + " giây");
            System.out.println("  Tổng thời gian               : " + (total / 1000.0) + " giây");
            System.out.println("=================================================");
            System.exit(0);
        } else {
            System.err.println("Giai đoạn 2 thất bại!");
            System.exit(1);
        }
    }
}
