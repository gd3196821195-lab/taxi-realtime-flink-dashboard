package org.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Properties;

public class JavaProducer {
    public static void main(String[] args) {
        Properties props = new Properties();

        // Kafka 服务器地址（你的 Ubuntu 虚拟机 IP）
        props.put("bootstrap.servers", "192.168.100.129:9092");

        // 序列化器
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        // 时间格式：yyyy-MM-dd HH:mm:ss
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

        try {
            for (int i = 1; i <= 10; i++) {
                String currentTime = LocalDateTime.now().format(formatter);

                // 按要求拼接消息内容
                String message = "id=23002370114,name=杜德浩,time=" + currentTime;

                ProducerRecord<String, String> record =
                        new ProducerRecord<>("student_topic", message);

                // 同步发送，便于确认是否成功
                producer.send(record).get();

                System.out.println("发送成功: " + message);

                Thread.sleep(1000);
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
        }
    }
}