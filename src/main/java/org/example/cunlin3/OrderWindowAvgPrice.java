package org.example.cunlin3;
import org.example.cunlin2.OrderDeserializationSchema;
import org.example.entity.Order;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.text.SimpleDateFormat;
import java.util.Date;

/**
 * @Title: OrderWindowAvgPrice
 * @Author yuxiang
 * @Package edu.neusfot.day7
 * @Date 2026/4/1 16:29
 * @description: 每10秒的商品平均价格
 */
public class OrderWindowAvgPrice {

    public static void main(String[] args) throws Exception {
        // 1. 环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // 方便观察输出顺序

        // 2. Kafka Source
        String bootstrapServers = "192.168.100.129:9092";
        String topic = "orders";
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
        // 3. 按产品ID分组
        KeyedStream<Order, Integer> keyedStream = orderStream
                .keyBy(Order::getProductId);//这就是方法引用
        // 4. 使用处理时间滚动窗口（10秒），并利用 ProcessWindowFunction 计算平均价格
        DataStream<String> resultStream = keyedStream
                .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .process(new ProcessWindowFunction<Order, String, Integer, TimeWindow>() {
                    @Override
                    public void process(Integer productId,
                                        Context context,
                                        Iterable<Order> elements,
                                        Collector<String> out) {
                        // 累加总金额和总数量
                        double totalAmount = 0.0;
                        int totalQuantity = 0;

                        for (Order order : elements) {
                            totalAmount += order.getPrice() * order.getQuantity();
                            totalQuantity += order.getQuantity();
                        }

                        double avgPrice = totalQuantity == 0 ? 0.0 : totalAmount / totalQuantity;

                        // 获取窗口起止时间（处理时间窗口的时间戳是系统时间，单位毫秒）
                        SimpleDateFormat sdf = new SimpleDateFormat("yyyy:MM:dd HH:mm:ss");
                        String startStr = sdf.format(new Date(context.window().getStart()));
                        String endStr = sdf.format(new Date(context.window().getEnd()));

                        // 格式化为可读字符串（可选）
                        String result = String.format(
                                "窗口 [%s, %s) | 产品ID: %d | 平均单价: %.2f",
                                startStr, endStr, productId, avgPrice
                        );
                        out.collect(result);
                    }
                });

        // 5. 控制台输出（唯一 Sink）
        resultStream.print();

        // 6. 执行作业
        env.execute("平均价格");
    }
}