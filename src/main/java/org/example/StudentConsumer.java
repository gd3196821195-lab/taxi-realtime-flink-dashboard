package org.example;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

public class StudentConsumer {
    public static void main(String[] args) {
        Properties props = new Properties();

        // Kafka 服务器地址
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "192.168.100.129:9092");

        // 消费者组
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "student-consumer-group");

        // 反序列化器
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");

        // 从最早的消息开始消费
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // 订阅 topic
        consumer.subscribe(Arrays.asList("student_topic"));

        ObjectMapper objectMapper = new ObjectMapper();

        System.out.println("StudentConsumer 已启动，正在消费 student_topic 中的数据...");

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    String jsonStr = record.value();

                    try {
                        JsonNode jsonNode = objectMapper.readTree(jsonStr);

                        String id = jsonNode.has("id") ? jsonNode.get("id").asText() : "未知";
                        String name = jsonNode.has("name") ? jsonNode.get("name").asText() : "未知";
                        String time = jsonNode.has("time") ? jsonNode.get("time").asText() : "未知";

                        // 格式转换后输出
                        String formattedResult = String.format(
                                "学生信息 -> 学号：%s，姓名：%s，时间：%s",
                                id, name, time
                        );

                        System.out.println(formattedResult);

                    } catch (Exception e) {
                        System.out.println("收到的数据不是合法 JSON，原始内容：" + jsonStr);
                    }
                }
            }
        } finally {
            consumer.close();
        }
    }
}