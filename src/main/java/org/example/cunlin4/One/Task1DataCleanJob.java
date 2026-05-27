package org.example.cunlin4.One;

import com.alibaba.fastjson.JSON;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;

import java.util.Properties;

public class Task1DataCleanJob {
    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "192.168.100.129:9092");
        props.setProperty("group.id", "task1-clean-group");
        props.setProperty("auto.offset.reset", "latest");

        FlinkKafkaConsumer<String> consumer = new FlinkKafkaConsumer<>(
                "test1",
                new SimpleStringSchema(),
                props
        );

        DataStream<String> source = env.addSource(consumer);

        DataStream<String> cleanStream = source
                .map(json -> JSON.parseObject(json))
                .filter(obj -> obj.getString("user_id") != null && !obj.getString("user_id").trim().isEmpty())
                .filter(obj -> {
                    String itemId = obj.getString("item_id");
                    return itemId != null && itemId.matches("i_[1-7]");
                })
                .filter(obj -> {
                    String action = obj.getString("action");
                    return "click".equals(action) || "purchase".equals(action);
                })
                .filter(obj -> {
                    Double amount = obj.getDouble("amount");
                    return amount != null && amount >= 0;
                })
                .map(obj -> obj.toJSONString());

        cleanStream.print("任务1清洗结果");

        env.execute("Task1DataCleanJob");
    }
}