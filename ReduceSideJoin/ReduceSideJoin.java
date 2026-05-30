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
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Thuật toán: Reduce-side Join (còn gọi là Repartition Join)
 *
 * Mô hình dữ liệu (UCI Online Retail II schema):
 *   customers.csv : cust_id,country
 *   orders.csv    : invoice_id,cust_id,stock_code,quantity,price,invoice_date
 *   Join key      : cust_id
 *   Output        : invoice_id,cust_id,country,stock_code,quantity,price,invoice_date
 *
 * Ý tưởng:
 *   - CustomerMapper emit (cust_id, "C|country")
 *   - OrderMapper    emit (cust_id, "O|invoice_id|stock_code|quantity|price|invoice_date")
 *   - Hadoop shuffle/sort gom tất cả bản ghi cùng cust_id về một Reducer
 *   - JoinReducer tách thành 2 nhóm C và O, thực hiện Cartesian Product cục bộ
 *
 * Dữ liệu: Dùng PrepareOnlineRetail.java (từ UCI file) hoặc DataGenerator.java (sinh tổng hợp)
 * Ưu điểm  : Không yêu cầu dữ liệu đầu vào được sắp xếp trước; hoạt động với mọi kích thước
 * Nhược điểm: Chi phí shuffle cao (cả hai bảng đều qua mạng); nhạy với data skew
 *
 * Cách biên dịch và chạy: xem run.md (mục Reduce-side Join)
 */
public class ReduceSideJoin {

    private static final String CUSTOMER_TAG = "C";
    private static final String ORDER_TAG    = "O";
    private static final char   SEP          = '|';

    // -------------------------------------------------------------------------
    // Mapper 1: Đọc customers.csv (cust_id,country), phát (cust_id, "C|country")
    // -------------------------------------------------------------------------
    public static class CustomerMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            // Bỏ qua dòng header hoặc dòng trống
            if (line.isEmpty() || line.startsWith("cust_id")) return;

            String[] p = line.split(",", -1);
            if (p.length < 2) return;

            outKey.set(p[0].trim());
            outVal.set(CUSTOMER_TAG + SEP + p[1].trim());  // "C|country"
            context.write(outKey, outVal);
        }
    }

    // -------------------------------------------------------------------------
    // Mapper 2: Đọc orders.csv (invoice_id,cust_id,stock_code,quantity,price,invoice_date)
    //           phát (cust_id, "O|invoice_id|stock_code|quantity|price|invoice_date")
    // -------------------------------------------------------------------------
    public static class OrderMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty() || line.startsWith("invoice_id")) return;

            String[] p = line.split(",", -1);
            if (p.length < 6) return;

            String invoiceId  = p[0].trim();
            String custId     = p[1].trim();
            String stockCode  = p[2].trim();
            String quantity   = p[3].trim();
            String price      = p[4].trim();
            String date       = p[5].trim();

            if (custId.isEmpty()) return;

            outKey.set(custId);
            outVal.set(ORDER_TAG + SEP + invoiceId + SEP + stockCode
                    + SEP + quantity + SEP + price + SEP + date);
            context.write(outKey, outVal);
        }
    }

    // -------------------------------------------------------------------------
    // Reducer: Ghép customer records và order records theo cust_id
    // Output: invoice_id,cust_id,country,stock_code,quantity,price,invoice_date
    // -------------------------------------------------------------------------
    public static class JoinReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outVal = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            List<String> customers = new ArrayList<>();
            List<String> orders    = new ArrayList<>();

            for (Text val : values) {
                String s = val.toString();
                if (s.startsWith(CUSTOMER_TAG + SEP)) {
                    customers.add(s.substring(2));   // bỏ "C|"
                } else if (s.startsWith(ORDER_TAG + SEP)) {
                    orders.add(s.substring(2));       // bỏ "O|"
                }
            }

            // Cartesian product cục bộ
            for (String c : customers) {
                // c = "country"
                String country = c.trim();

                for (String o : orders) {
                    // o = "invoice_id|stock_code|quantity|price|invoice_date"
                    String[] op = o.split("\\|", -1);
                    if (op.length < 5) continue;
                    String invoiceId = op[0], stockCode = op[1],
                           quantity  = op[2], price     = op[3], date = op[4];

                    outVal.set(invoiceId + "," + key + "," + country + ","
                            + stockCode + "," + quantity + "," + price + "," + date);
                    context.write(key, outVal);
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Main
    // -------------------------------------------------------------------------
    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Cách dùng: ReduceSideJoin <customers_input> <orders_input> <output>");
            System.err.println("Ví dụ   : hadoop jar reduce-side-join.jar ReduceSideJoin " +
                               "/join/customers /join/orders /join/out/reduce-side");
            System.err.println("Schema customers: cust_id,country");
            System.err.println("Schema orders   : invoice_id,cust_id,stock_code,quantity,price,invoice_date");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Reduce-side Join");
        job.setJarByClass(ReduceSideJoin.class);

        // Dùng MultipleInputs để chỉ định Mapper riêng cho từng nguồn
        MultipleInputs.addInputPath(job, new Path(args[0]), TextInputFormat.class, CustomerMapper.class);
        MultipleInputs.addInputPath(job, new Path(args[1]), TextInputFormat.class, OrderMapper.class);

        job.setReducerClass(JoinReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileOutputFormat.setOutputPath(job, new Path(args[2]));

        System.out.println("=================================================");
        System.out.println("BẮT ĐẦU: Reduce-side Join");
        System.out.println("  Customers : " + args[0]);
        System.out.println("  Orders    : " + args[1]);
        System.out.println("  Output    : " + args[2]);
        System.out.println("=================================================");

        long startTime = System.currentTimeMillis();
        boolean success = job.waitForCompletion(true);
        long duration = System.currentTimeMillis() - startTime;

        if (success) {
            System.out.println("=================================================");
            System.out.println("KẾT QUẢ: Reduce-side Join HOÀN THÀNH");
            System.out.println("Thời gian thực thi: " + (duration / 1000.0) + " giây");
            System.out.println("=================================================");
            System.exit(0);
        } else {
            System.err.println("Job thất bại!");
            System.exit(1);
        }
    }
}
