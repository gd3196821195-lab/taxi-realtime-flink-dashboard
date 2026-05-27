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
 * M-05：上下车 OD 流向统计
 *
 * 计算目标：
 * 1. 读取出租车订单数据
 * 2. 根据上车经纬度映射 from_zone
 * 3. 根据下车经纬度映射 to_zone
 * 4. 按 from_zone -> to_zone 统计每30分钟订单流向数量
 * 5. 写入 MySQL 表 ads_od_flow_top
 */
public class OdFlowJob {

    private static final String KAFKA_BROKER = "192.168.100.129:9092";
    private static final String INPUT_TOPIC = "taxi_trip_source";

    private static final String MYSQL_URL =
            "jdbc:mysql://192.168.100.129:3306/taxi_realtime"
                    + "?useUnicode=true"
                    + "&characterEncoding=utf8"
                    + "&serverTimezone=Asia/Shanghai"
                    + "&useSSL=false"
                    + "&allowPublicKeyRetrieval=true";

    /*
     * 保持和你 M-03 / M-04 成功时一致。
     * 你刚才 root 密码是 123456。
     */
    private static final String MYSQL_USER = "taxi";
    private static final String MYSQL_PASSWORD = "123456";

    private static final String LOCAL_CHECKPOINT_DIR = "D:\\flink-checkpoint\\taxi-od-ckp";

    public static void main(String[] args) throws Exception {

        prepareCheckpointDir();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(1);
        env.setRestartStrategy(RestartStrategies.noRestart());

        env.enableCheckpointing(10000);
        env.getCheckpointConfig().setCheckpointStorage(
                new File(LOCAL_CHECKPOINT_DIR).toURI().toString()
        );

        System.out.println("M-05 本地 Checkpoint 路径：" + new File(LOCAL_CHECKPOINT_DIR).toURI());

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setTopics(INPUT_TOPIC)
                .setGroupId("taxi-od-local-" + System.currentTimeMillis())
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

        SingleOutputStreamOperator<OdFlowMetric> odFlowStream = tripStream
                .assignTimestampsAndWatermarks(wm)
                .keyBy(trip -> {
                    String fromZone = ZoneUtil.getZone(
                            trip.getPickupLongitude(),
                            trip.getPickupLatitude()
                    );

                    String toZone = ZoneUtil.getZone(
                            trip.getDropoffLongitude(),
                            trip.getDropoffLatitude()
                    );

                    return fromZone + "->" + toZone;
                })
                .window(TumblingEventTimeWindows.of(Time.minutes(30)))
                .aggregate(new OdFlowAgg(), new OdFlowWindowResult())

                .name("M-05_上下车OD流向统计");

        odFlowStream.print("M-05 OD流向");

        odFlowStream.addSink(new OdFlowMysqlSink())
                .name("写入MySQL_ads_od_flow_top");

        env.execute("Taxi M-05 OD Flow Job Local");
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

    public static class OdFlowAcc {
        long orderCount;
    }

    public static class OdFlowAgg implements AggregateFunction<TaxiTrip, OdFlowAcc, OdFlowAcc> {

        @Override
        public OdFlowAcc createAccumulator() {
            return new OdFlowAcc();
        }

        @Override
        public OdFlowAcc add(TaxiTrip value, OdFlowAcc acc) {
            acc.orderCount++;
            return acc;
        }

        @Override
        public OdFlowAcc getResult(OdFlowAcc acc) {
            return acc;
        }

        @Override
        public OdFlowAcc merge(OdFlowAcc a, OdFlowAcc b) {
            OdFlowAcc acc = new OdFlowAcc();
            acc.orderCount = a.orderCount + b.orderCount;
            return acc;
        }
    }

    public static class OdFlowWindowResult
            extends ProcessWindowFunction<OdFlowAcc, OdFlowMetric, String, TimeWindow> {

        @Override
        public void process(String odKey,
                            Context context,
                            Iterable<OdFlowAcc> elements,
                            Collector<OdFlowMetric> out) {

            OdFlowAcc acc = elements.iterator().next();

            String[] zones = odKey.split("->", -1);
            String fromZone = zones.length > 0 ? zones[0] : "未知上车区域";
            String toZone = zones.length > 1 ? zones[1] : "未知下车区域";

            String windowStart = formatTime(context.window().getStart());
            String windowEnd = formatTime(context.window().getEnd());

            OdFlowMetric metric = new OdFlowMetric(
                    windowStart,
                    windowEnd,
                    fromZone,
                    toZone,
                    acc.orderCount
            );

            out.collect(metric);
        }
    }

    public static class OdFlowMysqlSink extends RichSinkFunction<OdFlowMetric> {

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

            String sql = "REPLACE INTO ads_od_flow_top "
                    + "(window_start, window_end, from_zone, to_zone, order_count) "
                    + "VALUES (?, ?, ?, ?, ?)";

            ps = connection.prepareStatement(sql);

            System.out.println("MySQL Sink 连接成功，目标表：ads_od_flow_top");
        }

        @Override
        public void invoke(OdFlowMetric value, Context context) throws Exception {
            ps.setString(1, value.getWindowStart());
            ps.setString(2, value.getWindowEnd());
            ps.setString(3, value.getFromZone());
            ps.setString(4, value.getToZone());
            ps.setLong(5, value.getOrderCount());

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