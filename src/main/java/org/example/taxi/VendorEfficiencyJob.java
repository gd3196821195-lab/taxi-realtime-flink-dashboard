package org.example.taxi;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;

/**
 * M-08：供应商服务效率对比
 *
 * 计算目标：
 * 1. 读取 Kafka 中的出租车订单数据
 * 2. 按 1 小时窗口统计不同 vendor_id 的订单规模、平均时长、平均载客数、缓存转发比例
 * 3. 对不同供应商进行 0-100 分归一化评分
 * 4. 写入 MySQL 表 ads_vendor_efficiency
 * 5. 后续大屏使用雷达图 + 条形图展示供应商服务效率
 */
public class VendorEfficiencyJob {

    private static final String KAFKA_BROKER = "192.168.100.129:9092";
    private static final String INPUT_TOPIC = "taxi_trip_source";

    private static final String MYSQL_URL =
            "jdbc:mysql://192.168.100.129:3306/taxi_realtime"
                    + "?useUnicode=true"
                    + "&characterEncoding=utf8"
                    + "&serverTimezone=Asia/Shanghai"
                    + "&useSSL=false"
                    + "&allowPublicKeyRetrieval=true";

    private static final String MYSQL_USER = "taxi";
    private static final String MYSQL_PASSWORD = "123456";

    private static final String LOCAL_CHECKPOINT_DIR = "D:\\flink-checkpoint\\taxi-vendor-ckp";

    public static void main(String[] args) throws Exception {

        prepareCheckpointDir();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(1);
        env.setRestartStrategy(RestartStrategies.noRestart());

        env.enableCheckpointing(10000);
        env.getCheckpointConfig().setCheckpointStorage(
                new File(LOCAL_CHECKPOINT_DIR).toURI().toString()
        );

        System.out.println("M-08 本地 Checkpoint 路径：" + new File(LOCAL_CHECKPOINT_DIR).toURI());

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setTopics(INPUT_TOPIC)
                .setGroupId("taxi-vendor-local-" + System.currentTimeMillis())
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "Kafka出租车订单Source"
        );

        SingleOutputStreamOperator<TaxiTrip> tripStream = kafkaStream
                .map(line -> {
                    try {
                        TaxiTrip trip = TaxiTrip.fromCsv(line);
                        if (trip == null) {
                            return null;
                        }
                        return trip;
                    } catch (Exception e) {
                        System.err.println("CSV解析失败：" + line);
                        System.err.println("失败原因：" + e.getMessage());
                        return null;
                    }
                })
                .filter(trip -> trip != null && trip.isValid())
                .name("出租车订单解析与清洗");

        WatermarkStrategy<TaxiTrip> wm = WatermarkStrategy
                .<TaxiTrip>forBoundedOutOfOrderness(Duration.ofSeconds(3))
                .withTimestampAssigner((event, timestamp) -> event.getPickupTimestamp());

        SingleOutputStreamOperator<VendorEfficiencyMetric> resultStream = tripStream
                .assignTimestampsAndWatermarks(wm)
                .windowAll(TumblingEventTimeWindows.of(Time.hours(1)))
                .process(new VendorEfficiencyWindowFunction())
                .name("M-08_供应商服务效率对比");

        resultStream.print("M-08供应商效率");

        resultStream.addSink(new VendorEfficiencyMysqlSink())
                .name("写入MySQL_ads_vendor_efficiency");

        env.execute("Taxi M-08 Vendor Efficiency Job Local");
    }

    private static void prepareCheckpointDir() {
        File dir = new File(LOCAL_CHECKPOINT_DIR);

        if (!dir.exists()) {
            boolean ok = dir.mkdirs();
            if (!ok) {
                throw new RuntimeException("本地 Checkpoint 目录创建失败：" + LOCAL_CHECKPOINT_DIR);
            }
        }

        if (!dir.canWrite()) {
            throw new RuntimeException("本地 Checkpoint 目录不可写：" + LOCAL_CHECKPOINT_DIR);
        }
    }

    /**
     * 每个 vendor 的窗口累加信息
     */
    public static class VendorAcc {
        long orderCount;
        long durationSum;
        long passengerSum;
        long storeFwdCount;
    }

    /**
     * 使用 windowAll 是为了在同一个窗口内拿到全部 vendor，
     * 方便进行横向归一化评分。
     */
    public static class VendorEfficiencyWindowFunction
            extends ProcessAllWindowFunction<TaxiTrip, VendorEfficiencyMetric, TimeWindow> {

        @Override
        public void process(Context context,
                            Iterable<TaxiTrip> elements,
                            Collector<VendorEfficiencyMetric> out) {

            Map<String, VendorAcc> vendorMap = new HashMap<>();

            for (TaxiTrip trip : elements) {
                String vendorId = String.valueOf(trip.getVendorId());

                VendorAcc acc = vendorMap.getOrDefault(vendorId, new VendorAcc());

                acc.orderCount++;
                acc.durationSum += trip.getTripDuration();
                acc.passengerSum += trip.getPassengerCount();

                if ("Y".equalsIgnoreCase(trip.getStoreAndFwdFlag())) {
                    acc.storeFwdCount++;
                }

                vendorMap.put(vendorId, acc);
            }

            if (vendorMap.isEmpty()) {
                return;
            }

            long maxOrderCount = 1;
            double minAvgDuration = Double.MAX_VALUE;
            double maxAvgPassenger = 0.0;

            for (VendorAcc acc : vendorMap.values()) {
                maxOrderCount = Math.max(maxOrderCount, acc.orderCount);

                double avgDurationMin = acc.durationSum * 1.0 / acc.orderCount / 60.0;
                minAvgDuration = Math.min(minAvgDuration, avgDurationMin);

                double avgPassenger = acc.passengerSum * 1.0 / acc.orderCount;
                maxAvgPassenger = Math.max(maxAvgPassenger, avgPassenger);
            }

            String windowStart = formatTime(context.window().getStart());
            String windowEnd = formatTime(context.window().getEnd());

            for (Map.Entry<String, VendorAcc> entry : vendorMap.entrySet()) {
                String vendorId = entry.getKey();
                VendorAcc acc = entry.getValue();

                double avgDurationMin = acc.durationSum * 1.0 / acc.orderCount / 60.0;
                double avgPassenger = acc.passengerSum * 1.0 / acc.orderCount;
                double storeFwdRate = acc.storeFwdCount * 100.0 / acc.orderCount;

                /*
                 * 评分说明：
                 * 1. orderScore：订单规模越高分越高
                 * 2. durationScore：平均时长越接近最短供应商，分数越高
                 * 3. passengerScore：平均载客数越高分越高
                 * 4. stableScore：store_and_fwd 比例越低，说明实时性越好，分数越高
                 */
                double orderScore = acc.orderCount * 100.0 / maxOrderCount;

                double durationScore = 100.0;
                if (avgDurationMin > 0 && minAvgDuration < Double.MAX_VALUE) {
                    durationScore = minAvgDuration / avgDurationMin * 100.0;
                }

                double passengerScore = 100.0;
                if (maxAvgPassenger > 0) {
                    passengerScore = avgPassenger / maxAvgPassenger * 100.0;
                }

                double stableScore = 100.0 - storeFwdRate;

                VendorEfficiencyMetric metric = new VendorEfficiencyMetric(
                        windowStart,
                        windowEnd,
                        vendorId,
                        acc.orderCount,
                        round(avgDurationMin),
                        round(avgPassenger),
                        round(storeFwdRate),
                        round(orderScore),
                        round(durationScore),
                        round(passengerScore),
                        round(stableScore)
                );

                out.collect(metric);
            }
        }
    }

    public static class VendorEfficiencyMysqlSink extends RichSinkFunction<VendorEfficiencyMetric> {

        private Connection connection;
        private PreparedStatement ps;

        @Override
        public void open(Configuration parameters) throws Exception {
            Class.forName("com.mysql.cj.jdbc.Driver");

            connection = DriverManager.getConnection(
                    MYSQL_URL,
                    MYSQL_USER,
                    MYSQL_PASSWORD
            );

            String sql = "REPLACE INTO ads_vendor_efficiency "
                    + "(window_start, window_end, vendor_id, order_count, avg_duration_min, avg_passenger, store_fwd_rate, "
                    + "order_score, duration_score, passenger_score, stable_score) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

            ps = connection.prepareStatement(sql);

            System.out.println("MySQL Sink 连接成功，目标表：ads_vendor_efficiency");
        }

        @Override
        public void invoke(VendorEfficiencyMetric value, Context context) throws Exception {
            ps.setString(1, value.getWindowStart());
            ps.setString(2, value.getWindowEnd());
            ps.setString(3, value.getVendorId());
            ps.setLong(4, value.getOrderCount());
            ps.setDouble(5, value.getAvgDurationMin());
            ps.setDouble(6, value.getAvgPassenger());
            ps.setDouble(7, value.getStoreFwdRate());
            ps.setDouble(8, value.getOrderScore());
            ps.setDouble(9, value.getDurationScore());
            ps.setDouble(10, value.getPassengerScore());
            ps.setDouble(11, value.getStableScore());

            ps.executeUpdate();

            System.out.println("写入MySQL成功：" + value);
        }

        @Override
        public void close() throws Exception {
            if (ps != null) {
                ps.close();
            }

            if (connection != null) {
                connection.close();
            }
        }
    }

    private static double round(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    public static String formatTime(long timestamp) {
        return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(timestamp));
    }
}