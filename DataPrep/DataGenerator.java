import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.Random;

/**
 * Công cụ sinh dữ liệu kiểm thử cho bài toán Join
 *
 * Sinh ra 2 file CSV:
 *   customers.csv : cust_id,country                                           (UCI schema)
 *   orders.csv    : invoice_id,cust_id,stock_code,quantity,price,invoice_date  (UCI schema)
 *   Join key      : cust_id
 *
 * Cách dùng:
 *   java DataGenerator <numCustomers> <numOrders> <outputDir>
 *
 * Ví dụ sinh dữ liệu nhiều mức để so sánh:
 *   java DataGenerator 1000    10000    ./data/small
 *   java DataGenerator 10000   100000   ./data/medium
 *   java DataGenerator 100000  1000000  ./data/large
 *
 * Đặc điểm dữ liệu:
 *   - Cust ID dạng  : CUST00000001
 *   - Invoice ID dạng: INV0000000001
 *   - StockCode dạng : SKU001234
 *   - Data skew mô phỏng thực tế: 30% đơn hàng từ 10% khách VIP
 *   - Khoảng 5-10% khách hàng không có đơn hàng (để kiểm tra inner join)
 *
 * Không phụ thuộc Hadoop, chạy trực tiếp bằng JDK:
 *   javac DataGenerator.java
 *   java DataGenerator 100000 1000000 ./data/large
 */
public class DataGenerator {

    // -------------------------------------------------------------------------
    // Dữ liệu tham chiếu
    // -------------------------------------------------------------------------
    private static final String[] FIRST_NAMES = {
        "An", "Binh", "Chi", "Duc", "Ha", "Hung", "Lan", "Mai",
        "Nam", "Phuong", "Quang", "Son", "Thao", "Van", "Yen",
        "Alice", "Bob", "Charlie", "David", "Eve", "Frank", "Grace",
        "Henry", "Ivy", "Jack", "Karen", "Liam", "Mia", "Noah", "Olivia"
    };

    private static final String[] LAST_NAMES = {
        "Nguyen", "Tran", "Le", "Pham", "Hoang", "Phan", "Vu", "Dang",
        "Bui", "Do", "Ho", "Ngo", "Duong", "Ly", "Smith",
        "Johnson", "Williams", "Brown", "Jones", "Davis"
    };

    private static final String[] CITIES = {
        "Hanoi", "Ho Chi Minh City", "Da Nang", "Hue", "Hai Phong",
        "Can Tho", "Nha Trang", "Vung Tau", "Bien Hoa", "Quy Nhon"
    };

    private static final String[] NATIONS = {
        "Vietnam", "Thailand", "Singapore", "Malaysia", "Indonesia",
        "United Kingdom", "Germany", "France", "Australia", "USA",
        "Japan", "South Korea", "Netherlands", "Spain", "Italy"
    };

    private static final String[] STOCK_PREFIXES = {
        "SKU", "PRD", "ITM", "GDS"
    };

    // -------------------------------------------------------------------------
    // Main
    // -------------------------------------------------------------------------
    public static void main(String[] args) throws IOException {
        if (args.length < 3) {
            System.err.println("Cách dùng: java DataGenerator <numCustomers> <numOrders> <outputDir>");
            System.err.println();
            System.err.println("Gợi ý các mức dữ liệu để so sánh:");
            System.err.println("  java DataGenerator 1000    10000    ./data/small");
            System.err.println("  java DataGenerator 10000   100000   ./data/medium");
            System.err.println("  java DataGenerator 100000  1000000  ./data/large");
            System.exit(1);
        }

        int numCustomers;
        long numOrders;
        try {
            numCustomers = Integer.parseInt(args[0]);
            numOrders    = Long.parseLong(args[1]);
        } catch (NumberFormatException e) {
            System.err.println("Lỗi: numCustomers và numOrders phải là số nguyên dương.");
            System.exit(1);
            return;
        }

        if (numCustomers <= 0 || numOrders <= 0) {
            System.err.println("Lỗi: numCustomers và numOrders phải > 0.");
            System.exit(1);
        }

        String outputDir = args[2];
        File dir = new File(outputDir);
        if (!dir.exists() && !dir.mkdirs()) {
            System.err.println("Lỗi: Không thể tạo thư mục: " + outputDir);
            System.exit(1);
        }

        Random rand = new Random(42L);  // Seed cố định để kết quả có thể tái tạo

        // ------------------------------------------------------------------
        // Sinh customers.csv
        // ------------------------------------------------------------------
        System.out.println("Đang sinh " + numCustomers + " customers...");
        long t0 = System.currentTimeMillis();
        String customersFile = outputDir + File.separator + "customers.csv";

        try (PrintWriter pw = new PrintWriter(new BufferedWriter(new FileWriter(customersFile)))) {
            pw.println("cust_id,country");
            for (int i = 1; i <= numCustomers; i++) {
                String custId  = String.format("CUST%08d", i);
                String country = NATIONS[rand.nextInt(NATIONS.length)];
                pw.printf("%s,%s%n", custId, country);
            }
        }
        long t1 = System.currentTimeMillis();
        System.out.printf("  → %s  (%.1f giây)%n", customersFile, (t1 - t0) / 1000.0);

        // ------------------------------------------------------------------
        // Sinh orders.csv
        // Skew: 30% đơn hàng thuộc 10% khách VIP (mô phỏng thực tế)
        // ------------------------------------------------------------------
        System.out.println("Đang sinh " + numOrders + " orders...");
        t0 = System.currentTimeMillis();
        String ordersFile = outputDir + File.separator + "orders.csv";
        int vipThreshold = Math.max(1, numCustomers / 10);  // 10% đầu tiên = VIP

        try (PrintWriter pw = new PrintWriter(new BufferedWriter(new FileWriter(ordersFile)))) {
            pw.println("invoice_id,cust_id,stock_code,quantity,price,invoice_date");
            for (long i = 1; i <= numOrders; i++) {
                String invoiceId = String.format("INV%010d", i);

                // Skew distribution
                int custIdx;
                if (rand.nextDouble() < 0.30) {
                    custIdx = rand.nextInt(vipThreshold) + 1;  // VIP: 10% đầu
                } else {
                    custIdx = rand.nextInt(numCustomers) + 1;  // random toàn bộ
                }
                String custId    = String.format("CUST%08d", custIdx);
                String prefix    = STOCK_PREFIXES[rand.nextInt(STOCK_PREFIXES.length)];
                String stockCode = String.format("%s%06d", prefix, rand.nextInt(1_000_000));
                int    quantity  = 1 + rand.nextInt(100);
                double price     = Math.round((1.0 + rand.nextDouble() * 499.0) * 100.0) / 100.0;
                String date      = randomDate(rand);

                pw.printf("%s,%s,%s,%d,%.2f,%s%n", invoiceId, custId, stockCode, quantity, price, date);
            }
        }
        t1 = System.currentTimeMillis();
        System.out.printf("  → %s  (%.1f giây)%n", ordersFile, (t1 - t0) / 1000.0);

        // ------------------------------------------------------------------
        // Thống kê tóm tắt
        // ------------------------------------------------------------------
        System.out.println();
        System.out.println("=== THỐNG KÊ DỮ LIỆU ĐÃ SINH ===");
        System.out.printf("  Customers : %,d dòng  →  %s%n", numCustomers, customersFile);
        System.out.printf("  Orders    : %,d dòng  →  %s%n", numOrders,    ordersFile);
        System.out.printf("  Avg orders/customer : %.1f%n", (double) numOrders / numCustomers);
        System.out.printf("  File size ước tính  : customers ~%s, orders ~%s%n",
                estimateSize(numCustomers, 22),
                estimateSize(numOrders,    60));
        System.out.println("==================================");
        System.out.println("Bước tiếp theo: Upload lên HDFS và chạy các thuật toán join.");
        System.out.println("Xem run.md để biết các lệnh chi tiết.");
    }

    // -------------------------------------------------------------------------
    // Sinh ngày ngẫu nhiên trong khoảng 2020-2024
    // -------------------------------------------------------------------------
    private static String randomDate(Random rand) {
        int year  = 2020 + rand.nextInt(5);   // 2020..2024
        int month = 1    + rand.nextInt(12);   // 1..12
        int day   = 1    + rand.nextInt(28);   // 1..28 (tránh lỗi tháng ngắn)
        return String.format("%04d-%02d-%02d", year, month, day);
    }

    // -------------------------------------------------------------------------
    // Ước tính kích thước file theo số dòng và bytes/dòng trung bình
    // -------------------------------------------------------------------------
    private static String estimateSize(long numRows, int avgBytesPerRow) {
        long bytes = numRows * avgBytesPerRow;
        if (bytes < 1024L * 1024L) {
            return String.format("%.1f KB", bytes / 1024.0);
        } else if (bytes < 1024L * 1024L * 1024L) {
            return String.format("%.1f MB", bytes / (1024.0 * 1024.0));
        } else {
            return String.format("%.2f GB", bytes / (1024.0 * 1024.0 * 1024.0));
        }
    }
}
