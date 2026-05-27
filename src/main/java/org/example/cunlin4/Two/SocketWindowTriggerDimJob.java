package org.example.cunlin4.Two;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;

public class SocketWindowTriggerDimJob {

    private static final String VM_IP = "127.0.0.1";
    private static final int SOCKET_PORT = 9999;

    private static final String REDIS_HOST = "127.0.0.1";
    private static final int REDIS_PORT = 6379;

    private static final String KAFKA_BROKER = "192.168.100.129:9092";
    private static final String RESULT_TOPIC = "avg_price_enriched";

    private static final String JDBC_URL =
            "jdbc:mysql://192.168.100.129:3306/flink_practice" +
                    "?useSSL=false" +
                    "&serverTimezone=Asia/Shanghai" +
                    "&allowPublicKeyRetrieval=true" +
                    "&characterEncoding=UTF-8";
    private static final String JDBC_USER = "root";
    private static final String JDBC_PASSWORD = "root";

    public static void main(String[] args) throws Exception {
        System.out.println("########## 当前启动的是 SocketWindowTriggerDimJob ##########");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<String> source = env.socketTextStream(VM_IP, SOCKET_PORT);

        SingleOutputStreamOperator<EnrichedAvgPriceResult> resultStream = source
                .map(line -> {
                    String[] arr = line.split(",");
                    if (arr.length != 4) {
                        throw new RuntimeException("输入格式错误，应为: orderId,itemId,price,eventTime，实际: " + line);
                    }

                    return new OrderEvent(
                            Integer.parseInt(arr[0].trim()),
                            Integer.parseInt(arr[1].trim()),
                            Double.parseDouble(arr[2].trim()),
                            Long.parseLong(arr[3].trim())
                    );
                })
                .returns(OrderEvent.class)
                .keyBy(OrderEvent::getItemId)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .process(new AvgPriceWithDimWindowFunc());

        resultStream
                .map(x -> "\n########## ENRICHED AVG RESULT ##########\n" + x + "\n")
                .print();

        KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(RESULT_TOPIC)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .build();

        resultStream
                .map(EnrichedAvgPriceResult::toJsonString)
                .sinkTo(kafkaSink);

        resultStream.addSink(new EnrichedRedisSink());
        resultStream.addSink(new EnrichedMySQLSink());

        env.execute("SocketWindowTriggerDimJob");
    }

    public static class OrderEvent {
        private int orderId;
        private int itemId;
        private double price;
        private long eventTime;

        public OrderEvent() {
        }

        public OrderEvent(int orderId, int itemId, double price, long eventTime) {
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

        public int getItemId() {
            return itemId;
        }

        public void setItemId(int itemId) {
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
                    ", itemId=" + itemId +
                    ", price=" + price +
                    ", eventTime=" + eventTime +
                    '}';
        }
    }

    public static class AvgPriceWithDimWindowFunc
            extends ProcessWindowFunction<OrderEvent, EnrichedAvgPriceResult, Integer, TimeWindow> {

        private transient Connection conn;
        private transient PreparedStatement ps;

        private static final Map<Integer, ProductDim> CACHE = new HashMap<>();

        @Override
        public void open(Configuration parameters) throws Exception {
            Class.forName("com.mysql.cj.jdbc.Driver");
            conn = DriverManager.getConnection(JDBC_URL, JDBC_USER, JDBC_PASSWORD);
            ps = conn.prepareStatement(
                    "SELECT product_id, product_name, brand, category FROM dim_product WHERE product_id = ?"
            );
            System.out.println("维表 MySQL 连接成功");
        }

        @Override
        public void process(Integer itemId,
                            Context context,
                            Iterable<OrderEvent> elements,
                            Collector<EnrichedAvgPriceResult> out) throws Exception {

            System.out.println("进入维表窗口 process，itemId=" + itemId);

            double sum = 0.0;
            long count = 0L;

            for (OrderEvent e : elements) {
                sum += e.getPrice();
                count++;
            }

            if (count == 0) {
                System.out.println("窗口内无数据，itemId=" + itemId);
                return;
            }

            double avg = Math.round((sum / count) * 100.0) / 100.0;

            ProductDim dim = queryDim(itemId);

            String productName = dim != null ? dim.getProductName() : "未知商品";
            String brand = dim != null ? dim.getBrand() : "未知品牌";
            String category = dim != null ? dim.getCategory() : "未知品类";

            EnrichedAvgPriceResult result = new EnrichedAvgPriceResult(
                    formatTime(context.window().getStart()),
                    formatTime(context.window().getEnd()),
                    itemId,
                    avg,
                    productName,
                    brand,
                    category
            );

            System.out.println("########## ENRICHED AVG RESULT ########## " + result);
            out.collect(result);
        }

        private ProductDim queryDim(int itemId) throws Exception {
            if (CACHE.containsKey(itemId)) {
                System.out.println("命中缓存，itemId=" + itemId);
                return CACHE.get(itemId);
            }

            ps.setInt(1, itemId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    ProductDim dim = new ProductDim(
                            rs.getInt("product_id"),
                            rs.getString("product_name"),
                            rs.getString("brand"),
                            rs.getString("category")
                    );
                    CACHE.put(itemId, dim);
                    System.out.println("查询维表成功，itemId=" + itemId + ", dim=" + dim);
                    return dim;
                }
            }

            System.out.println("维表未命中，itemId=" + itemId);
            return null;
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

    public static class EnrichedRedisSink extends RichSinkFunction<EnrichedAvgPriceResult> {
        private transient Jedis jedis;

        @Override
        public void open(Configuration parameters) {
            jedis = new Jedis(REDIS_HOST, REDIS_PORT);
            System.out.println("Redis连接成功");
        }

        @Override
        public void invoke(EnrichedAvgPriceResult value, Context context) {
            String key = "avg_price_enriched:" + value.getItemId();
            jedis.hset(key, "windowStart", value.getWindowStart());
            jedis.hset(key, "windowEnd", value.getWindowEnd());
            jedis.hset(key, "avgPrice", String.valueOf(value.getAvgPrice()));
            jedis.hset(key, "productName", value.getProductName());
            jedis.hset(key, "brand", value.getBrand());
            jedis.hset(key, "category", value.getCategory());

            System.out.println("########## 已写入 Redis ########## " + value);
        }

        @Override
        public void close() {
            if (jedis != null) {
                jedis.close();
            }
        }
    }

    public static class EnrichedMySQLSink extends RichSinkFunction<EnrichedAvgPriceResult> {
        private transient Connection conn;
        private transient PreparedStatement ps;

        @Override
        public void open(Configuration parameters) throws Exception {
            Class.forName("com.mysql.cj.jdbc.Driver");
            conn = DriverManager.getConnection(JDBC_URL, JDBC_USER, JDBC_PASSWORD);
            ps = conn.prepareStatement(
                    "REPLACE INTO avg_price_enriched(window_start, window_end, item_id, avg_price, product_name, brand, category) VALUES (?, ?, ?, ?, ?, ?, ?)"
            );
            System.out.println("结果表 MySQL连接成功");
        }

        @Override
        public void invoke(EnrichedAvgPriceResult value, Context context) throws Exception {
            ps.setString(1, value.getWindowStart());
            ps.setString(2, value.getWindowEnd());
            ps.setInt(3, value.getItemId());
            ps.setDouble(4, value.getAvgPrice());
            ps.setString(5, value.getProductName());
            ps.setString(6, value.getBrand());
            ps.setString(7, value.getCategory());

            int rows = ps.executeUpdate();
            System.out.println("########## 已写入 avg_price_enriched ########## rows=" + rows + " value=" + value);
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