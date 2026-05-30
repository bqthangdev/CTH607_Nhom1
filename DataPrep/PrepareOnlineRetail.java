import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Tiền xử lý LOCAL: Tách file UCI Online Retail II thành 2 file CSV
 *
 * Chạy trên máy Ubuntu LOCAL (không cần Hadoop).
 * Sau khi chạy xong, dùng hdfs dfs -put để upload lên HDFS.
 *
 * File đầu vào (local):
 *   online_retail_II.csv — cột: Invoice(0), StockCode(1), Description(2),
 *                               Quantity(3), InvoiceDate(4), Price(5),
 *                               Customer ID(6), Country(7)
 *   Lưu ý: Description có thể chứa dấu phẩy → dùng regex CSV split
 *
 * File đầu ra (local):
 *   <output_dir>/customers.csv : cust_id,country                                         (dedup)
 *   <output_dir>/orders.csv    : invoice_id,cust_id,stock_code,quantity,price,invoice_date
 *
 * Cách biên dịch và chạy:
 *   javac PrepareOnlineRetail.java
 *   java PrepareOnlineRetail /home/ubuntu/online_retail_II.csv ./output
 *
 * Sau đó upload lên HDFS:
 *   hdfs dfs -mkdir -p /join-demo/uci/customers /join-demo/uci/orders
 *   hdfs dfs -put ./output/customers.csv /join-demo/uci/customers/
 *   hdfs dfs -put ./output/orders.csv    /join-demo/uci/orders/
 */
public class PrepareOnlineRetail {

    /**
     * Regex split CSV: tách theo dấu phẩy KHÔNG nằm trong cặp nháy kép.
     * Xử lý trường Description của UCI có thể chứa phẩy.
     */
    private static final String CSV_REGEX = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)";

    // Chỉ số cột UCI Online Retail II
    private static final int COL_INVOICE    = 0;
    private static final int COL_STOCK_CODE = 1;
    // COL_DESCRIPTION = 2 — bỏ qua
    private static final int COL_QUANTITY   = 3;
    private static final int COL_DATE       = 4;
    private static final int COL_PRICE      = 5;
    private static final int COL_CUST_ID    = 6;
    private static final int COL_COUNTRY    = 7;
    private static final int MIN_COLS       = 8;

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Cách dùng: java PrepareOnlineRetail <uci_input_csv> <output_dir>");
            System.err.println("Ví dụ   : java PrepareOnlineRetail /home/ubuntu/online_retail_II.csv ./output");
            System.err.println();
            System.err.println("Output:");
            System.err.println("  <output_dir>/customers.csv : cust_id,country");
            System.err.println("  <output_dir>/orders.csv    : invoice_id,cust_id,stock_code,quantity,price,invoice_date");
            System.exit(1);
        }

        File inputFile = new File(args[0]);
        if (!inputFile.exists()) {
            System.err.println("Lỗi: Không tìm thấy file: " + args[0]);
            System.exit(1);
        }

        File outputDir = new File(args[1]);
        if (!outputDir.exists() && !outputDir.mkdirs()) {
            System.err.println("Lỗi: Không thể tạo thư mục output: " + args[1]);
            System.exit(1);
        }

        File customersFile = new File(outputDir, "customers.csv");
        File ordersFile    = new File(outputDir, "orders.csv");

        // LinkedHashMap giữ thứ tự chèn — cust_id đầu tiên gặp được giữ lại
        Map<String, String> customerMap = new LinkedHashMap<>();
        long orderCount = 0;
        long skippedCount = 0;
        long totalLines = 0;

        System.out.println("Đang đọc: " + inputFile.getAbsolutePath());
        long t0 = System.currentTimeMillis();

        // --- Pass 1: đọc toàn bộ file, thu thập customers + ghi orders ---
        try (BufferedReader br = new BufferedReader(new FileReader(inputFile));
             PrintWriter ordersWriter = new PrintWriter(new BufferedWriter(new FileWriter(ordersFile)))) {

            ordersWriter.println("invoice_id,cust_id,stock_code,quantity,price,invoice_date");

            String line;
            boolean firstLine = true;
            while ((line = br.readLine()) != null) {
                totalLines++;
                if (firstLine) {
                    firstLine = false;
                    continue;  // bỏ qua dòng header
                }
                line = line.trim();
                if (line.isEmpty()) continue;

                String[] p = line.split(CSV_REGEX, -1);
                if (p.length < MIN_COLS) { skippedCount++; continue; }

                String invoiceId = strip(p[COL_INVOICE]);
                String stockCode = strip(p[COL_STOCK_CODE]);
                String quantityS = strip(p[COL_QUANTITY]);
                String date      = strip(p[COL_DATE]);
                String price     = strip(p[COL_PRICE]);
                String custId    = strip(p[COL_CUST_ID]);
                String country   = strip(p[COL_COUNTRY]);

                // Bỏ qua nếu thiếu Customer ID
                if (custId.isEmpty()) { skippedCount++; continue; }

                // Bỏ qua dòng có số lượng âm hoặc 0 (trả hàng)
                try {
                    if (Double.parseDouble(quantityS) <= 0) { skippedCount++; continue; }
                } catch (NumberFormatException e) {
                    skippedCount++;
                    continue;
                }

                // Thu thập customer (dedup: giữ country đầu tiên gặp)
                customerMap.putIfAbsent(custId, country);

                // Ghi dòng orders
                ordersWriter.println(invoiceId + "," + custId + "," + stockCode + ","
                        + quantityS + "," + price + "," + date);
                orderCount++;
            }
        }

        // --- Ghi customers.csv ---
        try (PrintWriter custWriter = new PrintWriter(new BufferedWriter(new FileWriter(customersFile)))) {
            custWriter.println("cust_id,country");
            for (Map.Entry<String, String> e : customerMap.entrySet()) {
                custWriter.println(e.getKey() + "," + e.getValue());
            }
        }

        long t1 = System.currentTimeMillis();

        System.out.println();
        System.out.println("=== KẾT QUẢ ===");
        System.out.printf("  Tổng dòng đọc  : %,d  (bao gồm header)%n", totalLines);
        System.out.printf("  Dòng bỏ qua    : %,d%n", skippedCount);
        System.out.printf("  Customers (dedup): %,d  → %s%n", customerMap.size(), customersFile.getPath());
        System.out.printf("  Orders           : %,d  → %s%n", orderCount, ordersFile.getPath());
        System.out.printf("  Thời gian        : %.1f giây%n", (t1 - t0) / 1000.0);
        System.out.println();
        System.out.println("Bước tiếp theo — upload lên HDFS:");
        System.out.println("  hdfs dfs -mkdir -p /join-demo/uci/customers /join-demo/uci/orders");
        System.out.println("  hdfs dfs -put " + customersFile.getPath() + " /join-demo/uci/customers/");
        System.out.println("  hdfs dfs -put " + ordersFile.getPath()    + " /join-demo/uci/orders/");
    }

    /** Xóa khoảng trắng đầu/cuối và dấu nháy kép bao quanh field. */
    private static String strip(String s) {
        return s.trim().replaceAll("^\"|\"$", "");
    }
}


/**
 * Tiền xử lý: Tách file UCI Online Retail II thành 2 bảng để phục vụ Join
 *
 * File đầu vào (1 file CSV từ UCI Machine Learning Repository):
 *   Invoice(0), StockCode(1), Description(2), Quantity(3),
 *   InvoiceDate(4), Price(5), Customer ID(6), Country(7)
 *   Lưu ý: Trường Description có thể chứa dấu phẩy → cần regex split
 *
 * File đầu ra:
 *   customers.csv : cust_id,country                                          (dedup)
 *   orders.csv    : invoice_id,cust_id,stock_code,quantity,price,invoice_date
 *
 * Pipeline gồm 2 job:
 *   Job 1 — Trích xuất + dedup customers (Reduce-side dedup)
 *   Job 2 — Trích xuất orders (Map-only)
 *
 * Cách biên dịch và chạy:
 *   hadoop com.sun.tools.javac.Main PrepareOnlineRetail.java
 *   jar cf prepare.jar PrepareOnlineRetail*.class
 *   hadoop jar prepare.jar PrepareOnlineRetail \
 *       /join-demo/uci/online_retail_II.csv \
 *       /join-demo/customers \
 *       /join-demo/orders
 */
public class PrepareOnlineRetail {

    /**
     * Regex dùng để split dòng CSV có thể chứa dấu phẩy trong field có dấu nháy kép.
     * Pattern: phân tách bởi dấu phẩy KHÔNG nằm bên trong cặp nháy kép.
     * (Tương tự sample.java)
     */
    private static final String CSV_REGEX = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)";

    // Chỉ số cột UCI Online Retail II
    private static final int COL_INVOICE    = 0;
    private static final int COL_STOCK_CODE = 1;
    // COL_DESCRIPTION = 2 — bỏ qua (có thể chứa phẩy)
    private static final int COL_QUANTITY   = 3;
    private static final int COL_DATE       = 4;
    private static final int COL_PRICE      = 5;
    private static final int COL_CUST_ID    = 6;
    private static final int COL_COUNTRY    = 7;
    private static final int MIN_COLS       = 8;

    // =========================================================================
    // JOB 1: Trích xuất customers (cust_id → country), dedup qua Reducer
    // =========================================================================

    public static class CustomerExtractMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] p = line.split(CSV_REGEX, -1);
            if (p.length < MIN_COLS) return;

            String custId  = p[COL_CUST_ID].trim().replaceAll("^\"|\"$", "");
            String country = p[COL_COUNTRY].trim().replaceAll("^\"|\"$", "");

            // Bỏ qua dòng header và dòng không có Customer ID
            if (custId.isEmpty() || custId.equalsIgnoreCase("Customer ID")
                    || custId.equalsIgnoreCase("CustomerID")) return;

            outKey.set(custId);
            outVal.set(country);
            context.write(outKey, outVal);
        }
    }

    public static class CustomerDeduplicateReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outVal = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            // Lấy country đầu tiên (dedup theo cust_id)
            String country = "";
            for (Text val : values) {
                if (country.isEmpty()) {
                    country = val.toString().trim();
                }
            }
            // Output: cust_id,country
            outVal.set(country);
            context.write(key, outVal);
        }
    }

    // =========================================================================
    // JOB 2: Trích xuất orders (Map-only)
    // =========================================================================

    public static class OrderExtractMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] p = line.split(CSV_REGEX, -1);
            if (p.length < MIN_COLS) return;

            String invoiceId = p[COL_INVOICE].trim().replaceAll("^\"|\"$", "");
            String stockCode = p[COL_STOCK_CODE].trim().replaceAll("^\"|\"$", "");
            String quantityS = p[COL_QUANTITY].trim().replaceAll("^\"|\"$", "");
            String date      = p[COL_DATE].trim().replaceAll("^\"|\"$", "");
            String price     = p[COL_PRICE].trim().replaceAll("^\"|\"$", "");
            String custId    = p[COL_CUST_ID].trim().replaceAll("^\"|\"$", "");

            // Bỏ qua dòng header và dòng không có Customer ID
            if (invoiceId.isEmpty() || invoiceId.equalsIgnoreCase("Invoice")
                    || custId.isEmpty() || custId.equalsIgnoreCase("Customer ID")
                    || custId.equalsIgnoreCase("CustomerID")) return;

            // Bỏ qua dòng có số lượng âm hoặc bằng 0 (trả hàng)
            try {
                if (Double.parseDouble(quantityS) <= 0) return;
            } catch (NumberFormatException e) {
                return;  // không phải số → bỏ qua
            }

            // Output: invoice_id,cust_id,stock_code,quantity,price,invoice_date
            outVal.set(invoiceId + "," + custId + "," + stockCode + ","
                    + quantityS + "," + price + "," + date);
            context.write(NullWritable.get(), outVal);
        }
    }

    // =========================================================================
    // Main
    // =========================================================================
    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Cách dùng: PrepareOnlineRetail <uci_input> <customers_output> <orders_output>");
            System.err.println("Ví dụ   : hadoop jar prepare.jar PrepareOnlineRetail \\");
            System.err.println("              /join-demo/uci/online_retail_II.csv \\");
            System.err.println("              /join-demo/customers \\");
            System.err.println("              /join-demo/orders");
            System.err.println();
            System.err.println("Input schema (UCI Online Retail II):");
            System.err.println("  Invoice,StockCode,Description,Quantity,InvoiceDate,Price,CustomerID,Country");
            System.err.println();
            System.err.println("Output schema:");
            System.err.println("  customers.csv : cust_id,country");
            System.err.println("  orders.csv    : invoice_id,cust_id,stock_code,quantity,price,invoice_date");
            System.exit(1);
        }

        String uciInput       = args[0];
        String customersOutput = args[1];
        String ordersOutput   = args[2];

        Configuration conf = new Configuration();

        // -----------------------------------------------------------------------
        // Job 1: Trích xuất + dedup customers
        // -----------------------------------------------------------------------
        System.out.println("=== Job 1: Trích xuất customers ===");
        long t0 = System.currentTimeMillis();

        Job job1 = Job.getInstance(conf, "PrepareOnlineRetail - Customers");
        job1.setJarByClass(PrepareOnlineRetail.class);

        job1.setMapperClass(CustomerExtractMapper.class);
        job1.setReducerClass(CustomerDeduplicateReducer.class);
        job1.setNumReduceTasks(1);  // single output file → part-r-00000

        job1.setMapOutputKeyClass(Text.class);
        job1.setMapOutputValueClass(Text.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job1, new Path(uciInput));
        FileOutputFormat.setOutputPath(job1, new Path(customersOutput));

        // Xoá output cũ nếu tồn tại
        FileSystem fs = FileSystem.get(conf);
        if (fs.exists(new Path(customersOutput))) {
            fs.delete(new Path(customersOutput), true);
        }

        boolean ok1 = job1.waitForCompletion(true);
        long t1 = System.currentTimeMillis();
        System.out.printf("Job 1 %s  (%.1f giây)%n",
                ok1 ? "HOÀN THÀNH" : "THẤT BẠI", (t1 - t0) / 1000.0);

        if (!ok1) {
            System.exit(1);
        }

        // -----------------------------------------------------------------------
        // Job 2: Trích xuất orders (Map-only)
        // -----------------------------------------------------------------------
        System.out.println("=== Job 2: Trích xuất orders ===");
        t0 = System.currentTimeMillis();

        Job job2 = Job.getInstance(conf, "PrepareOnlineRetail - Orders");
        job2.setJarByClass(PrepareOnlineRetail.class);

        job2.setMapperClass(OrderExtractMapper.class);
        job2.setNumReduceTasks(0);  // Map-only

        job2.setMapOutputKeyClass(NullWritable.class);
        job2.setMapOutputValueClass(Text.class);
        job2.setOutputKeyClass(NullWritable.class);
        job2.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job2, new Path(uciInput));
        FileOutputFormat.setOutputPath(job2, new Path(ordersOutput));

        if (fs.exists(new Path(ordersOutput))) {
            fs.delete(new Path(ordersOutput), true);
        }

        boolean ok2 = job2.waitForCompletion(true);
        t1 = System.currentTimeMillis();
        System.out.printf("Job 2 %s  (%.1f giây)%n",
                ok2 ? "HOÀN THÀNH" : "THẤT BẠI", (t1 - t0) / 1000.0);

        System.exit(ok2 ? 0 : 1);
    }
}
