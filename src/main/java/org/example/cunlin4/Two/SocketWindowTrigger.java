package org.example.cunlin4.Two;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;


import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.Date;

/**
 * 每10秒的商品平均价格
 * 事件时间，允许乱序3秒，允许延迟5秒，侧输出流，自定义触发器
 * 输出：窗口起止时间、商品ID、平均价格
 * 写入 Kafka、Redis、MySQL
 */
public class SocketWindowTrigger {

    private static final String VM_IP = "127.0.0.1";
    private static final int SOCKET_PORT = 9999;

    private static final String KAFKA_BROKER = "192.168.100.129:9092";
    private static final String RESULT_TOPIC = "avg_price_result";

    private static final String REDIS_HOST = "127.0.0.1";
    private static final int REDIS_PORT = 6379;

    private static final String JDBC_URL =
            "jdbc:mysql://192.168.100.129:3306/flink_practice" +
                    "?useSSL=false" +
                    "&serverTimezone=Asia/Shanghai" +
                    "&allowPublicKeyRetrieval=true" +
                    "&characterEncoding=UTF-8";
    private static final String JDBC_USER = "root";
    private static final String JDBC_PASSWORD = "root";

    private static final OutputTag<OrderEvent> LATE_TAG =
            new OutputTag<OrderEvent>("late-order-data") {};

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<String> source = env.socketTextStream(VM_IP, SOCKET_PORT);

        SingleOutputStreamOperator<AvgPriceResult> resultStream = source
                .map(line -> {
                    String[] arr = line.split(",");
                    if (arr.length != 4) {
                        throw new RuntimeException("输入格式错误，应为: orderId,itemId,price,eventTime，实际数据: " + line);
                    }

                    return new OrderEvent(
                            Integer.parseInt(arr[0].trim()),
                            arr[1].trim(),
                            Double.parseDouble(arr[2].trim()),
                            Long.parseLong(arr[3].trim())
                    );
                })
                .returns(OrderEvent.class)
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy
                                .<OrderEvent>forBoundedOutOfOrderness(Duration.ofSeconds(3))
                                .withTimestampAssigner(new SerializableTimestampAssigner<OrderEvent>() {
                                    @Override
                                    public long extractTimestamp(OrderEvent element, long recordTimestamp) {
                                        return element.getEventTime();
                                    }
                                })
                )
                .keyBy(OrderEvent::getItemId)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))

                .allowedLateness(Time.seconds(5))
                .sideOutputLateData(LATE_TAG)
                .aggregate(new AvgPriceAgg(), new AvgPriceWindowFunc());

        resultStream
                .map(x -> "=== 平均价格结果 === " + x)
                .print();

        DataStream<OrderEvent> lateStream = resultStream.getSideOutput(LATE_TAG);
        lateStream
                .map(x -> "=== 侧输出流迟到数据 === " + x)
                .print();

//        KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
//                .setBootstrapServers(KAFKA_BROKER)
//                .setRecordSerializer(
//                        KafkaRecordSerializationSchema.builder()
//                                .setTopic(RESULT_TOPIC)
//                                .setValueSerializationSchema(new SimpleStringSchema())
//                                .build()
//                )
//                .build();
//
//        resultStream
//                .map(AvgPriceResult::toJsonString)
//                .sinkTo(kafkaSink);

        resultStream.addSink(new RedisSink());
        resultStream.addSink(new MySQLSink());

        env.execute("SocketWindowTrigger_AvgPriceJob");
    }

    public static class OrderEvent {
        private int orderId;
        private String itemId;
        private double price;
        private long eventTime;

        public OrderEvent() {
        }

        public OrderEvent(int orderId, String itemId, double price, long eventTime) {
            this.orderId = orderId;
            this.itemId = itemId;
            this.price = price;
            this.eventTime = eventTime;
        }

        public int getOrderId() {
            return orderId;
        }

        public void setOrderId(int orderId) {
            this.orderId = orderId;
        }

        public String getItemId() {
            return itemId;
        }

        public void setItemId(String itemId) {
            this.itemId = itemId;
        }

        public double getPrice() {
            return price;
        }

        public void setPrice(double price) {
            this.price = price;
        }

        public long getEventTime() {
            return eventTime;
        }

        public void setEventTime(long eventTime) {
            this.eventTime = eventTime;
        }

        @Override
        public String toString() {
            return "OrderEvent{" +
                    "orderId=" + orderId +
                    ", itemId='" + itemId + '\'' +
                    ", price=" + price +
                    ", eventTime=" + eventTime +
                    '}';
        }
    }

    public static class AvgPriceResult {
        private String windowStart;
        private String windowEnd;
        private String itemId;
        private double avgPrice;

        public AvgPriceResult() {
        }

        public AvgPriceResult(String windowStart, String windowEnd, String itemId, double avgPrice) {
            this.windowStart = windowStart;
            this.windowEnd = windowEnd;
            this.itemId = itemId;
            this.avgPrice = avgPrice;
        }

        public String getWindowStart() {
            return windowStart;
        }

        public void setWindowStart(String windowStart) {
            this.windowStart = windowStart;
        }

        public String getWindowEnd() {
            return windowEnd;
        }

        public void setWindowEnd(String windowEnd) {
            this.windowEnd = windowEnd;
        }

        public String getItemId() {
            return itemId;
        }

        public void setItemId(String itemId) {
            this.itemId = itemId;
        }

        public double getAvgPrice() {
            return avgPrice;
        }

        public void setAvgPrice(double avgPrice) {
            this.avgPrice = avgPrice;
        }

        public String toJsonString() {
            return "{"
                    + "\"windowStart\":\"" + windowStart + "\","
                    + "\"windowEnd\":\"" + windowEnd + "\","
                    + "\"itemId\":\"" + itemId + "\","
                    + "\"avgPrice\":" + avgPrice
                    + "}";
        }

        @Override
        public String toString() {
            return "AvgPriceResult{" +
                    "windowStart='" + windowStart + '\'' +
                    ", windowEnd='" + windowEnd + '\'' +
                    ", itemId='" + itemId + '\'' +
                    ", avgPrice=" + avgPrice +
                    '}';
        }
    }

    public static class AvgAccumulator {
        private double sum;
        private long count;

        public AvgAccumulator() {
        }

        public AvgAccumulator(double sum, long count) {
            this.sum = sum;
            this.count = count;
        }

        public double getSum() {
            return sum;
        }

        public void setSum(double sum) {
            this.sum = sum;
        }

        public long getCount() {
            return count;
        }

        public void setCount(long count) {
            this.count = count;
        }
    }

    public static class AvgPriceAgg implements AggregateFunction<OrderEvent, AvgAccumulator, Double> {

        @Override
        public AvgAccumulator createAccumulator() {
            return new AvgAccumulator(0.0, 0L);
        }

        @Override
        public AvgAccumulator add(OrderEvent value, AvgAccumulator acc) {
            acc.setSum(acc.getSum() + value.getPrice());
            acc.setCount(acc.getCount() + 1);
            return acc;
        }

        @Override
        public Double getResult(AvgAccumulator acc) {
            if (acc.getCount() == 0) {
                return 0.0;
            }
            return acc.getSum() / acc.getCount();
        }

        @Override
        public AvgAccumulator merge(AvgAccumulator a, AvgAccumulator b) {
            return new AvgAccumulator(a.getSum() + b.getSum(), a.getCount() + b.getCount());
        }
    }

    public static class AvgPriceWindowFunc extends ProcessWindowFunction<Double, AvgPriceResult, String, TimeWindow> {
        @Override
        public void process(String itemId,
                            Context context,
                            Iterable<Double> elements,
                            Collector<AvgPriceResult> out) {

            Double avg = elements.iterator().next();

            out.collect(new AvgPriceResult(
                    formatTime(context.window().getStart()),
                    formatTime(context.window().getEnd()),
                    itemId,
                    Math.round(avg * 100.0) / 100.0
            ));
        }
    }

    public static class RedisSink extends RichSinkFunction<AvgPriceResult> {
        private transient Jedis jedis;

        @Override
        public void open(Configuration parameters) {
            jedis = new Jedis(REDIS_HOST, REDIS_PORT);
            System.out.println("Redis连接成功");
        }

        @Override
        public void invoke(AvgPriceResult value, Context context) {
            String key = "avg_price:" + value.getItemId();
            jedis.hset(key, "windowStart", value.getWindowStart());
            jedis.hset(key, "windowEnd", value.getWindowEnd());
            jedis.hset(key, "avgPrice", String.valueOf(value.getAvgPrice()));
        }

        @Override
        public void close() {
            if (jedis != null) {
                jedis.close();
            }
        }
    }

    public static class MySQLSink extends RichSinkFunction<AvgPriceResult> {
        private transient Connection conn;
        private transient PreparedStatement ps;

        @Override
        public void open(Configuration parameters) throws Exception {
            Class.forName("com.mysql.cj.jdbc.Driver");
            conn = DriverManager.getConnection(JDBC_URL, JDBC_USER, JDBC_PASSWORD);
            ps = conn.prepareStatement(
                    "REPLACE INTO avg_price_result(window_start, window_end, item_id, avg_price) VALUES (?, ?, ?, ?)"
            );
            System.out.println("MySQL连接成功");
        }

        @Override
        public void invoke(AvgPriceResult value, Context context) throws Exception {
            ps.setString(1, value.getWindowStart());
            ps.setString(2, value.getWindowEnd());
            ps.setString(3, value.getItemId());
            ps.setDouble(4, value.getAvgPrice());
            ps.executeUpdate();
        }

        @Override
        public void close() throws Exception {
            if (ps != null) {
                ps.close();
            }
            if (conn != null) {
                conn.close();
            }
        }
    }

    public static String formatTime(long ts) {
        return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(ts));
    }
}