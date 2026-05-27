package org.example.taxi;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.Collector;

import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.text.SimpleDateFormat;
import java.util.Date;

/**
 * M-07：异常长时订单预警
 *
 * 计算目标：
 * 1. 读取 Kafka 中的出租车订单数据
 * 2. 根据 trip_duration 计算行程时长分钟数
 * 3. 根据上下车经纬度估算行程距离
 * 4. 根据距离和时长计算平均速度
 * 5. 超过 P95 行程时长或速度异常的订单输出预警
 * 6. 写入 MySQL 表 ads_long_duration_alert
 */
public class LongDurationAlertJob {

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

    private static final String LOCAL_CHECKPOINT_DIR = "D:\\flink-checkpoint\\taxi-alert-ckp";

    /**
     * 根据数据分析文档，trip_duration 的 P95 大约为 34.35 分钟。
     * 这里设置为 35 分钟，便于解释和实现。
     */
    private static final double LONG_DURATION_THRESHOLD_MIN = 35.0;

    /**
     * 平均速度低于 3 km/h，认为可能存在严重拥堵或异常长时订单。
     */
    private static final double LOW_SPEED_THRESHOLD_KMH = 3.0;

    /**
     * 平均速度高于 120 km/h，认为可能是经纬度或时长异常数据。
     */
    private static final double HIGH_SPEED_THRESHOLD_KMH = 120.0;

    public static void main(String[] args) throws Exception {

        prepareCheckpointDir();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(1);
        env.setRestartStrategy(RestartStrategies.noRestart());

        env.enableCheckpointing(10000);
        env.getCheckpointConfig().setCheckpointStorage(
                new File(LOCAL_CHECKPOINT_DIR).toURI().toString()
        );

        System.out.println("M-07 本地 Checkpoint 路径：" + new File(LOCAL_CHECKPOINT_DIR).toURI());

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setTopics(INPUT_TOPIC)
                .setGroupId("taxi-alert-local-" + System.currentTimeMillis())
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        env.fromSource(
                        source,
                        org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(),
                        "Kafka出租车订单Source"
                )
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
                .flatMap(new AlertFlatMapFunction())
                .name("M-07_异常长时订单预警")
                .print("M-07异常预警");

        env.fromSource(
                        source,
                        org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(),
                        "Kafka出租车订单Source-MySQL"
                )
                .map(line -> {
                    try {
                        TaxiTrip trip = TaxiTrip.fromCsv(line);
                        if (trip == null) {
                            return null;
                        }
                        return trip;
                    } catch (Exception e) {
                        return null;
                    }
                })
                .filter(trip -> trip != null && trip.isValid())
                .flatMap(new AlertFlatMapFunction())
                .addSink(new AlertMysqlSink())
                .name("写入MySQL_ads_long_duration_alert");

        env.execute("Taxi M-07 Long Duration Alert Job Local");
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
     * 异常订单判断逻辑
     */
    public static class AlertFlatMapFunction extends RichFlatMapFunction<TaxiTrip, LongDurationAlertMetric> {

        @Override
        public void flatMap(TaxiTrip trip, Collector<LongDurationAlertMetric> out) {

            double durationMin = trip.getTripDuration() / 60.0;
            durationMin = Math.round(durationMin * 100.0) / 100.0;

            double distanceKm = DistanceUtil.distanceKm(
                    trip.getPickupLongitude(),
                    trip.getPickupLatitude(),
                    trip.getDropoffLongitude(),
                    trip.getDropoffLatitude()
            );

            double speedKmh = 0.0;
            if (durationMin > 0) {
                speedKmh = distanceKm / (durationMin / 60.0);
            }
            speedKmh = Math.round(speedKmh * 100.0) / 100.0;

            boolean longDuration = durationMin >= LONG_DURATION_THRESHOLD_MIN;
            boolean lowSpeed = distanceKm >= 0.3 && speedKmh > 0 && speedKmh <= LOW_SPEED_THRESHOLD_KMH;
            boolean highSpeed = speedKmh >= HIGH_SPEED_THRESHOLD_KMH;

            if (!longDuration && !lowSpeed && !highSpeed) {
                return;
            }

            String alertLevel;
            String alertReason;

            if (longDuration && lowSpeed) {
                alertLevel = "HIGH";
                alertReason = "长时低速订单，可能存在严重拥堵或绕路";
            } else if (longDuration) {
                alertLevel = "MID";
                alertReason = "行程时长超过P95阈值";
            } else if (lowSpeed) {
                alertLevel = "MID";
                alertReason = "平均速度过低";
            } else {
                alertLevel = "HIGH";
                alertReason = "平均速度异常偏高，疑似数据异常";
            }

            LongDurationAlertMetric metric = new LongDurationAlertMetric(
                    trip.getId(),
                    formatTime(trip.getPickupTimestamp()),
                    durationMin,
                    distanceKm,
                    speedKmh,
                    trip.getPickupLongitude(),
                    trip.getPickupLatitude(),
                    trip.getDropoffLongitude(),
                    trip.getDropoffLatitude(),
                    alertLevel,
                    alertReason
            );

            out.collect(metric);
        }
    }

    /**
     * MySQL Sink
     */
    public static class AlertMysqlSink extends RichSinkFunction<LongDurationAlertMetric> {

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

            String sql = "REPLACE INTO ads_long_duration_alert "
                    + "(id, pickup_time, duration_min, distance_km, speed_kmh, pickup_lon, pickup_lat, dropoff_lon, dropoff_lat, alert_level, alert_reason) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

            ps = connection.prepareStatement(sql);

            System.out.println("MySQL Sink 连接成功，目标表：ads_long_duration_alert");
        }

        @Override
        public void invoke(LongDurationAlertMetric value, Context context) throws Exception {
            ps.setString(1, value.getId());
            ps.setString(2, value.getPickupTime());
            ps.setDouble(3, value.getDurationMin());
            ps.setDouble(4, value.getDistanceKm());
            ps.setDouble(5, value.getSpeedKmh());
            ps.setDouble(6, value.getPickupLon());
            ps.setDouble(7, value.getPickupLat());
            ps.setDouble(8, value.getDropoffLon());
            ps.setDouble(9, value.getDropoffLat());
            ps.setString(10, value.getAlertLevel());
            ps.setString(11, value.getAlertReason());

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