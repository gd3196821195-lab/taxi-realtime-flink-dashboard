package org.example.taxi;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.BufferedReader;
import java.io.FileReader;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;

/**
 * CSV 数据模拟器：
 * 从本地 train.csv 读取出租车订单数据，发送到虚拟机 Kafka Topic：taxi_trip_source
 */
public class TaxiCsvProducer {

    private static final String BROKER = "192.168.100.129:9092";
    private static final String TOPIC = "taxi_trip_source";

    /**
     * 这里改成你 Windows 本地 train.csv 的真实路径
     * 注意：Windows 路径里的 \ 要写成 \\
     */
    private static final String CSV_PATH = "D:\\untitled\\src\\main\\java\\org\\example\\taxi\\train.csv";

    private static final int LIMIT = 5000;

    private static final DateTimeFormatter FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    public static void main(String[] args) throws Exception {

        List<String> lines = new ArrayList<>();

        BufferedReader br = new BufferedReader(new FileReader(CSV_PATH));

        String header = br.readLine();
        System.out.println("CSV表头：" + header);

        String line;
        int readCount = 0;

        while ((line = br.readLine()) != null && readCount < LIMIT) {
            lines.add(line);
            readCount++;
        }

        br.close();

        // 按上车时间排序，方便 Flink 事件时间窗口更稳定地产生结果
        lines.sort(Comparator.comparing(TaxiCsvProducer::extractPickupTime));

        Properties props = new Properties();
        props.put("bootstrap.servers", BROKER);
        props.put("acks", "all");
        props.put("retries", 3);
        props.put("linger.ms", 5);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        int count = 0;

        for (String data : lines) {
            producer.send(new ProducerRecord<>(TOPIC, null, data));
            count++;

            if (count % 100 == 0) {
                System.out.println("已发送 " + count + " 条出租车订单数据到 Kafka Topic：" + TOPIC);
                Thread.sleep(300);
            }
        }

        producer.flush();
        producer.close();

        System.out.println("出租车 CSV 数据发送完成，总发送：" + count + " 条");
    }

    private static LocalDateTime extractPickupTime(String line) {
        try {
            String[] arr = line.split(",", -1);
            return LocalDateTime.parse(arr[2].trim(), FORMATTER);
        } catch (Exception e) {
            return LocalDateTime.MIN;
        }
    }
}