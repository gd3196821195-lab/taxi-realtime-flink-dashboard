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
 * M-04：上车热点空间分布
 *
 * 计算目标：
 * 根据 pickup_longitude / pickup_latitude 将订单映射到经纬度网格，
 * 每10分钟统计各网格上车次数，识别打车人数较多的热点区域。
 */
public class PickupHotspotJob {

    private static final String KAFKA_BROKER = "192.168.100.129:9092";
    private static final String INPUT_TOPIC = "taxi_trip_source";

    private static final String MYSQL_URL =
            "jdbc:mysql://192.168.100.129:3306/taxi_realtime"
                    + "?useUnicode=true"
                    + "&characterEncoding=utf8"
                    + "&serverTimezone=Asia/Shanghai"
                    + "&useSSL=false"
                    + "&allowPublicKeyRetrieval=true";

    /**
     * 这里保持和你刚才 M-03 跑通时一致。
     * 如果你刚才用的是 taxi 用户，就改成 taxi。
     */
    private static final String MYSQL_USER = "taxi";
    private static final String MYSQL_PASSWORD = "123456";

    /**
     * M-04 单独用一个 checkpoint 目录，避免和 M-03 冲突
     */
    private static final String LOCAL_CHECKPOINT_DIR = "D:\\flink-checkpoint\\taxi-hotspot-ckp";

    public static void main(String[] args) throws Exception {

        prepareCheckpointDir();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(1);
        env.setRestartStrategy(RestartStrategies.noRestart());

        env.enableCheckpointing(10000);
        env.getCheckpointConfig().setCheckpointStorage(
                new File(LOCAL_CHECKPOINT_DIR).toURI().toString()
        );

        System.out.println("M-04 本地 Checkpoint 路径：" + new File(LOCAL_CHECKPOINT_DIR).toURI());

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setTopics(INPUT_TOPIC)
                .setGroupId("taxi-hotspot-local-" + System.currentTimeMillis())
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

        SingleOutputStreamOperator<PickupHotspotMetric> hotspotStream = tripStream
                .assignTimestampsAndWatermarks(wm)
                .keyBy(trip -> GridUtil.toGridId(
                        trip.getPickupLongitude(),
                        trip.getPickupLatitude()
                ))
                .window(TumblingEventTimeWindows.of(Time.minutes(10)))
                .aggregate(new HotspotAgg(), new HotspotWindowResult())
                .filter(metric -> metric.getPickupCount() >= 2)
                .name("M-04_上车热点空间分布统计");

        hotspotStream.print("M-04上车热点");

        hotspotStream.addSink(new HotspotMysqlSink())
                .name("写入MySQL_ads_pickup_hotspot");

        env.execute("Taxi M-04 Pickup Hotspot Job Local");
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
     * 热点聚合累加器
     */
    public static class HotspotAcc {
        long pickupCount;
    }

    /**
     * 每个网格只统计上车次数
     */
    public static class HotspotAgg implements AggregateFunction<TaxiTrip, HotspotAcc, HotspotAcc> {

        @Override
        public HotspotAcc createAccumulator() {
            return new HotspotAcc();
        }

        @Override
        public HotspotAcc add(TaxiTrip value, HotspotAcc acc) {
            acc.pickupCount++;
            return acc;
        }

        @Override
        public HotspotAcc getResult(HotspotAcc acc) {
            return acc;
        }

        @Override
        public HotspotAcc merge(HotspotAcc a, HotspotAcc b) {
            HotspotAcc acc = new HotspotAcc();
            acc.pickupCount = a.pickupCount + b.pickupCount;
            return acc;
        }
    }

    /**
     * 生成窗口结果
     */
    public static class HotspotWindowResult
            extends ProcessWindowFunction<HotspotAcc, PickupHotspotMetric, String, TimeWindow> {

        @Override
        public void process(String gridId,
                            Context context,
                            Iterable<HotspotAcc> elements,
                            Collector<PickupHotspotMetric> out) {

            HotspotAcc acc = elements.iterator().next();

            double centerLon = GridUtil.getCenterLon(gridId);
            double centerLat = GridUtil.getCenterLat(gridId);

            String hotLevel = getHotLevel(acc.pickupCount);

            String windowStart = formatTime(context.window().getStart());
            String windowEnd = formatTime(context.window().getEnd());

            PickupHotspotMetric metric = new PickupHotspotMetric(
                    windowStart,
                    windowEnd,
                    gridId,
                    centerLon,
                    centerLat,
                    acc.pickupCount,
                    hotLevel
            );

            out.collect(metric);
        }
    }

    /**
     * 根据订单数划分热点等级
     */
    private static String getHotLevel(long count) {
        if (count >= 20) {
            return "HIGH";
        } else if (count >= 8) {
            return "MID";
        } else {
            return "LOW";
        }
    }

    /**
     * MySQL Sink
     */
    public static class HotspotMysqlSink extends RichSinkFunction<PickupHotspotMetric> {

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

            String sql = "REPLACE INTO ads_pickup_hotspot "
                    + "(window_start, window_end, grid_id, center_lon, center_lat, pickup_count, hot_level) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?)";

            ps = connection.prepareStatement(sql);

            System.out.println("MySQL Sink 连接成功，目标表：ads_pickup_hotspot");
        }

        @Override
        public void invoke(PickupHotspotMetric value, Context context) throws Exception {
            ps.setString(1, value.getWindowStart());
            ps.setString(2, value.getWindowEnd());
            ps.setString(3, value.getGridId());
            ps.setDouble(4, value.getCenterLon());
            ps.setDouble(5, value.getCenterLat());
            ps.setLong(6, value.getPickupCount());
            ps.setString(7, value.getHotLevel());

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