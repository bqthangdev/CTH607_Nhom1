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
     * Xử lý trường Description của UCI có thể chứa dấu phẩy.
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
