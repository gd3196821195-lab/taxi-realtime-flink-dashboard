package org.example.cunlin2;

import org.example.entity.Order;
import org.example.entity.OrderWithTimeStr;
import org.example.entity.RedisSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.TimeZone;

/**
 * @Title: KafkaProuductSource
 * @Author yuxiang
 * @Date 2026/3/29 19:22
 * @description: kafka的flinksource
 */
public class KafkaProductSource {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        String bootstrapServers = "192.168.100.129:9092";
        String topic = "tt";
        String groupId = "flink-order-group";

        KafkaSource<Order> kafkaSource = KafkaSource.<Order>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setDeserializer(new OrderDeserializationSchema())
                .build();

        DataStream<Order> orderStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Order Source"
        );

        DataStream<OrderWithTimeStr> orderWithTimeStrStream = orderStream.map(new MapFunction<Order, OrderWithTimeStr>() {
            private final SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");

            @Override
            public OrderWithTimeStr map(Order order) throws Exception {
                sdf.setTimeZone(TimeZone.getTimeZone("Asia/Shanghai"));
                String timeStr = sdf.format(new Date(order.getTimestamp()));
                return new OrderWithTimeStr(order, timeStr);
            }
        });

        KeyedStream<OrderWithTimeStr, Integer> keyedStream = orderWithTimeStrStream
                .keyBy(OrderWithTimeStr::getProductId);

        DataStream<ProductAvgPrice> avgPriceStream = orderStream
                .map(order -> {
                    return new Tuple3<>(order.getProductId(), order.getPrice(), order.getQuantity());
                })
                .returns(Types.TUPLE(Types.INT, Types.DOUBLE, Types.INT))
                .keyBy(t -> t.f0)
                .reduce((t1, t2) -> new Tuple3<>(t1.f0, t1.f1 + t2.f1, t1.f2 + t2.f2))
                .map(t -> new ProductAvgPrice(t.f0, t.f1 / t.f2));

//        orderStream.print();
        avgPriceStream.print();

        String resultTopic = "product-avg-price";
        KafkaSink<ProductAvgPrice> kafkaSink = KafkaSink.<ProductAvgPrice>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(resultTopic)
                        .setValueSerializationSchema(new ProductAvgPriceSerializer())
                        .build()
                )
                .build();
        avgPriceStream.sinkTo(kafkaSink);

        String redisHost = "localhost";
        int redisPort = 6379;
        avgPriceStream.addSink(new RedisSink(redisHost, redisPort, 4));

        String jdbcUrl = "jdbc:mysql://192.168.100.129:3306/realtime?useSSL=false&serverTimezone=Asia/Shanghai&characterEncoding=utf8";
        String username = "root";
        String password = "123456";
        String tableName = "product_avg_price";

        JdbcExecutionOptions execOptions = JdbcExecutionOptions.builder()
                .withBatchSize(1)
                .withBatchIntervalMs(0L)
                .build();

        JdbcConnectionOptions connOptions = new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                .withUrl(jdbcUrl)
                .withDriverName("com.mysql.cj.jdbc.Driver")
                .withUsername(username)
                .withPassword(password)
                .build();

        avgPriceStream.addSink(JdbcSink.sink(
                "INSERT INTO " + tableName + " (product_id, avg_price) VALUES (?, ?) " +
                        "ON DUPLICATE KEY UPDATE avg_price = VALUES(avg_price)",
                (JdbcStatementBuilder<ProductAvgPrice>) (ps, p) -> {
                    ps.setInt(1, p.productId);
                    ps.setDouble(2, p.avgPrice);
                },
                execOptions,
                connOptions
        ));

        env.execute("测试连通");
    }
}