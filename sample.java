import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class TopCustomerPerCountry {

    public static class TopCustomerMapper extends Mapper<Object, Text, Text, Text> {
        private Text countryKey = new Text();
        private Text customerValue = new Text();

        @Override
        public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();

            if (line.startsWith("Invoice,") || line.contains("InvoiceDate")) {
                return;
            }

            String[] tokens = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)");

            if (tokens.length >= 8) {
                try {
                    String quantityStr = tokens[3].trim();
                    String priceStr = tokens[5].trim();
                    String customerId = tokens[6].trim();
                    String country = tokens[7].trim();

                    if (!customerId.isEmpty() && !customerId.equalsIgnoreCase("null")) {
                        int quantity = Integer.parseInt(quantityStr);
                        double price = Double.parseDouble(priceStr);
                        double totalValue = quantity * price;

                        if (totalValue > 0) {
                            countryKey.set(country);
                            customerValue.set(customerId + " - " + ":" + totalValue);
                            context.write(countryKey, customerValue);
                        }
                    }
                } catch (NumberFormatException e) {
                }
            }
        }
    }

    public static class TopCustomerReducer extends Reducer<Text, Text, Text, Text> {
        private Text resultValue = new Text();

        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            Map<String, Double> customerSpendingMap = new HashMap<>();

            for (Text val : values) {
                String[] parts = val.toString().split(":");
                if (parts.length == 2) {
                    String customerId = parts[0];
                    double amount = Double.parseDouble(parts[1]);

                    customerSpendingMap.put(customerId, customerSpendingMap.getOrDefault(customerId, 0.0) + amount);
                }
            }

            String topCustomerId = "";
            double maxSpending = -1.0;

            for (Map.Entry<String, Double> entry : customerSpendingMap.entrySet()) {
                if (entry.getValue() > maxSpending) {
                    maxSpending = entry.getValue();
                    topCustomerId = entry.getKey();
                }
            }

            if (!topCustomerId.isEmpty()) {
                resultValue.set(topCustomerId + " - " + String.format("%.2f", maxSpending));
                context.write(key, resultValue);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Sử dụng: TopCustomerPerCountry <input path> <output path>");
            System.exit(-1);
        }

        Configuration conf = new Configuration();

        conf.set("mapreduce.map.memory.mb", "256");
        conf.set("mapreduce.reduce.memory.mb", "256");
        conf.set("mapreduce.map.java.opts", "-Xmx200m");
        conf.set("mapreduce.reduce.java.opts", "-Xmx200m");
        conf.set("mapreduce.task.io.sort.mb", "50"); 

        Job job = Job.getInstance(conf, "Top Customer Per Country");
        job.setJarByClass(TopCustomerPerCountry.class);
        
        job.setMapperClass(TopCustomerMapper.class);
        job.setReducerClass(TopCustomerReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        long startTime = System.currentTimeMillis();
        
        boolean success = job.waitForCompletion(true);
        
        long endTime = System.currentTimeMillis();
        long duration = endTime - startTime;

        if (success) {
            System.out.println("=================================================");
            System.out.println("KẾT QUẢ CHẠY JOB TÌM TOP CUSTOMER:");
            System.out.println("Tổng thời gian thực thi: " + (duration / 1000.0) + " giây");
            System.out.println("=================================================");
            System.exit(0);
        } else {
            System.exit(1);
        }
    }
}