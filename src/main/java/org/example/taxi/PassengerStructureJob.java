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
 * M-06：乘客数结构与时段变化
 *
 * 计算目标：
 * 1. 读取 Kafka 中的出租车订单数据
 * 2. 使用 pickup_datetime 作为事件时间
 * 3. 每 1 小时统计不同乘客数分桶的订单量
 * 4. 计算不同乘客数类型在当前小时窗口中的占比
 * 5. 写入 MySQL 表 ads_passenger_structure
 */
public class PassengerStructureJob {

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

    private static final String LOCAL_CHECKPOINT_DIR = "D:\\flink-checkpoint\\taxi-passenger-ckp";

    public static void main(String[] args) throws Exception {

        prepareCheckpointDir();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(1);
        env.setRestartStrategy(RestartStrategies.noRestart());

        env.enableCheckpointing(10000);
        env.getCheckpointConfig().setCheckpointStorage(
                new File(LOCAL_CHECKPOINT_DIR).toURI().toString()
        );

        System.out.println("M-06 本地 Checkpoint 路径：" + new File(LOCAL_CHECKPOINT_DIR).toURI());

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setTopics(INPUT_TOPIC)
                .setGroupId("taxi-passenger-local-" + System.currentTimeMillis())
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

        SingleOutputStreamOperator<PassengerStructureMetric> resultStream = tripStream
                .assignTimestampsAndWatermarks(wm)
                .windowAll(TumblingEventTimeWindows.of(Time.hours(1)))
                .process(new PassengerStructureWindowFunction())
                .name("M-06_乘客数结构与时段变化");

        resultStream.print("M-06乘客结构");

        resultStream.addSink(new PassengerStructureMysqlSink())
                .name("写入MySQL_ads_passenger_structure");

        env.execute("Taxi M-06 Passenger Structure Job Local");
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
     * 每小时窗口内统计乘客数结构：
     * 1人、2人、3人、4人、5人及以上
     */
    public static class PassengerStructureWindowFunction
            extends ProcessAllWindowFunction<TaxiTrip, PassengerStructureMetric, TimeWindow> {

        @Override
        public void process(Context context,
                            Iterable<TaxiTrip> elements,
                            Collector<PassengerStructureMetric> out) {

            Map<String, Long> bucketCountMap = new HashMap<>();
            long total = 0;

            for (TaxiTrip trip : elements) {
                String bucket = getPassengerBucket(trip.getPassengerCount());
                bucketCountMap.put(bucket, bucketCountMap.getOrDefault(bucket, 0L) + 1);
                total++;
            }

            if (total == 0) {
                return;
            }

            String windowStart = formatTime(context.window().getStart());
            String windowEnd = formatTime(context.window().getEnd());

            String[] bucketOrder = {"1人", "2人", "3人", "4人", "5人及以上"};

            for (String bucket : bucketOrder) {
                long count = bucketCountMap.getOrDefault(bucket, 0L);

                if (count == 0) {
                    continue;
                }

                double rate = count * 1.0 / total;
                rate = Math.round(rate * 10000.0) / 100.0;

                PassengerStructureMetric metric = new PassengerStructureMetric(
                        windowStart,
                        windowEnd,
                        bucket,
                        count,
                        rate
                );

                out.collect(metric);
            }
        }
    }

    /**
     * 乘客数分桶规则
     */
    private static String getPassengerBucket(int passengerCount) {
        if (passengerCount <= 1) {
            return "1人";
        } else if (passengerCount == 2) {
            return "2人";
        } else if (passengerCount == 3) {
            return "3人";
        } else if (passengerCount == 4) {
            return "4人";
        } else {
            return "5人及以上";
        }
    }

    /**
     * MySQL Sink
     */
    public static class PassengerStructureMysqlSink extends RichSinkFunction<PassengerStructureMetric> {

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

            String sql = "REPLACE INTO ads_passenger_structure "
                    + "(window_start, window_end, passenger_bucket, order_count, rate) "
                    + "VALUES (?, ?, ?, ?, ?)";

            ps = connection.prepareStatement(sql);

            System.out.println("MySQL Sink 连接成功，目标表：ads_passenger_structure");
        }

        @Override
        public void invoke(PassengerStructureMetric value, Context context) throws Exception {
            ps.setString(1, value.getWindowStart());
            ps.setString(2, value.getWindowEnd());
            ps.setString(3, value.getPassengerBucket());
            ps.setLong(4, value.getOrderCount());
            ps.setDouble(5, value.getRate());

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