package org.example.taxi;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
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

/**
 * M-03：5分钟出租车订单量与平均行程时长
 *
 * 本地 IDEA 调试版：
 * 1. 从虚拟机 Kafka 读取 taxi_trip_source
 * 2. 解析 train.csv 中的出租车订单数据
 * 3. 使用 pickup_datetime 作为事件时间
 * 4. 5分钟滚动窗口统计订单量、平均行程时长、乘客数合计
 * 5. 输出控制台并写入虚拟机 MySQL
 */
public class FiveMinOrderDurationJob {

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

    /**
     * 改成你虚拟机 MySQL 的真实密码
     */
    private static final String MYSQL_PASSWORD = "123456";

    /**
     * 本地 IDEA 调试用 checkpoint 目录。
     * 先用 C 盘，避免 D 盘权限问题。
     */
    private static final String LOCAL_CHECKPOINT_DIR = "D:\\flink-checkpoint\\taxi-ckp";

    public static void main(String[] args) throws Exception {

        prepareCheckpointDir();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(1);

        /*
         * 关键：先关闭自动重启。
         * 否则一旦 MySQL 或 Kafka 有问题，控制台会一直弹红色重启日志，看不到真正错误。
         */
        env.setRestartStrategy(RestartStrategies.noRestart());

        /*
         * 本地 IDEA 调试使用 file checkpoint。
         * 不要用 hdfs://，否则本地 IDEA 容易报 Hadoop classpath 问题。
         */
        env.enableCheckpointing(10000);
        env.getCheckpointConfig().setCheckpointStorage(
                new File(LOCAL_CHECKPOINT_DIR).toURI().toString()
        );

        System.out.println("本地 Checkpoint 路径：" + new File(LOCAL_CHECKPOINT_DIR).toURI());

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setTopics(INPUT_TOPIC)
                /*
                 * 每次运行都用新的 groupId，确保能从 earliest 读取 Producer 已经发过的数据。
                 */
                .setGroupId("taxi-five-min-local-" + System.currentTimeMillis())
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
                            System.err.println("跳过空数据或表头：" + line);
                            return null;
                        }

                        return trip;
                    } catch (Exception e) {
                        System.err.println("CSV解析失败：" + line);
                        System.err.println("失败原因：" + e.getMessage());
                        return null;
                    }
                })
                .filter(trip -> {
                    boolean ok = trip != null && trip.isValid();
                    if (!ok && trip != null) {
                        System.err.println("过滤异常订单：" + trip.getId());
                    }
                    return ok;
                })
                .name("出租车订单解析与清洗");

        WatermarkStrategy<TaxiTrip> wm = WatermarkStrategy
                .<TaxiTrip>forBoundedOutOfOrderness(Duration.ofSeconds(3))
                .withTimestampAssigner((event, timestamp) -> event.getPickupTimestamp());

        SingleOutputStreamOperator<FiveMinMetric> resultStream = tripStream
                .assignTimestampsAndWatermarks(wm)
                .keyBy(trip -> "global")
                .window(TumblingEventTimeWindows.of(Time.minutes(5)))
                .aggregate(new FiveMinAgg(), new FiveMinWindowResult())
                .name("M-03_5分钟订单量与平均行程时长");

        resultStream.print("M-03结果");

        resultStream.addSink(new FiveMinMysqlSink())
                .name("写入MySQL_ads_5min_order_duration");

        env.execute("Taxi M-03 Five Minute Order Duration Job Local");
    }

    private static void prepareCheckpointDir() {
        File dir = new File(LOCAL_CHECKPOINT_DIR);

        if (!dir.exists()) {
            boolean ok = dir.mkdirs();
            if (!ok) {
                throw new RuntimeException("本地 Checkpoint 目录创建失败，请手动创建：" + LOCAL_CHECKPOINT_DIR);
            }
        }

        if (!dir.canWrite()) {
            throw new RuntimeException("本地 Checkpoint 目录不可写，请换成其他目录：" + LOCAL_CHECKPOINT_DIR);
        }
    }

    public static class FiveMinAcc {
        long count;
        long durationSum;
        long passengerSum;
    }

    public static class FiveMinAgg implements AggregateFunction<TaxiTrip, FiveMinAcc, FiveMinAcc> {

        @Override
        public FiveMinAcc createAccumulator() {
            return new FiveMinAcc();
        }

        @Override
        public FiveMinAcc add(TaxiTrip value, FiveMinAcc acc) {
            acc.count++;
            acc.durationSum += value.getTripDuration();
            acc.passengerSum += value.getPassengerCount();
            return acc;
        }

        @Override
        public FiveMinAcc getResult(FiveMinAcc acc) {
            return acc;
        }

        @Override
        public FiveMinAcc merge(FiveMinAcc a, FiveMinAcc b) {
            FiveMinAcc acc = new FiveMinAcc();
            acc.count = a.count + b.count;
            acc.durationSum = a.durationSum + b.durationSum;
            acc.passengerSum = a.passengerSum + b.passengerSum;
            return acc;
        }
    }

    public static class FiveMinWindowResult
            extends ProcessWindowFunction<FiveMinAcc, FiveMinMetric, String, TimeWindow> {

        @Override
        public void process(String key,
                            Context context,
                            Iterable<FiveMinAcc> elements,
                            Collector<FiveMinMetric> out) {

            FiveMinAcc acc = elements.iterator().next();

            double avgDurationMin = 0.0;

            if (acc.count > 0) {
                avgDurationMin = acc.durationSum * 1.0 / acc.count / 60.0;
            }

            avgDurationMin = Math.round(avgDurationMin * 100.0) / 100.0;

            String windowStart = formatTime(context.window().getStart());
            String windowEnd = formatTime(context.window().getEnd());

            FiveMinMetric metric = new FiveMinMetric(
                    windowStart,
                    windowEnd,
                    acc.count,
                    avgDurationMin,
                    acc.passengerSum
            );

            out.collect(metric);
        }
    }

    public static class FiveMinMysqlSink extends RichSinkFunction<FiveMinMetric> {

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

            String sql = "REPLACE INTO ads_5min_order_duration "
                    + "(window_start, window_end, order_count, avg_duration_min, passenger_sum) "
                    + "VALUES (?, ?, ?, ?, ?)";

            ps = connection.prepareStatement(sql);

            System.out.println("MySQL Sink 连接成功，目标表：ads_5min_order_duration");
        }

        @Override
        public void invoke(FiveMinMetric value, Context context) throws Exception {
            ps.setString(1, value.getWindowStart());
            ps.setString(2, value.getWindowEnd());
            ps.setLong(3, value.getOrderCount());
            ps.setDouble(4, value.getAvgDurationMin());
            ps.setLong(5, value.getPassengerSum());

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

    public static String formatTime(long timestamp) {
        return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(timestamp));
    }
}