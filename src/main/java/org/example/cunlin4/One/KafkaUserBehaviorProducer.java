package org.example.cunlin4.One;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Kafka 生产者，生成固定 7 种产品 ID，用户 ID 高概率重复。
 */
public class KafkaUserBehaviorProducer {

    private static final String TOPIC = "test1";
    private static final String BOOTSTRAP_SERVERS = "192.168.100.129:9092"; // 修改为实际地址

    private static final Random RANDOM = new Random();
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT);

    // 用户ID池配置
    private static final int USER_POOL_SIZE = 30;
    private static final double USE_EXISTING_USER_PROB = 0.8;
    private static final List<String> userPool = new ArrayList<>();
    private static int nextUserIdNum = 10000;

    // 固定 7 种产品 ID
    private static final List<String> PRODUCT_IDS = Arrays.asList("i_1", "i_2", "i_3", "i_4", "i_5", "i_6", "i_7");

    // 行为类型及概率
    private static final String[] ACTIONS = {"click", "purchase"};
    private static final int[] ACTION_PROBS = {80, 20};  // 80% click, 20% purchase

    static {
        for (int i = 0; i < USER_POOL_SIZE; i++) {
            userPool.add("u_" + (nextUserIdNum++));
        }
    }

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.println("Kafka 生产者已启动，主题: " + TOPIC);
            while (true) {
                String json = generateBehaviorJson();
                String key = extractUserId(json);
                producer.send(new ProducerRecord<>(TOPIC, key, json),
                        (metadata, exception) -> {
                            if (exception == null) {
                                System.out.printf("发送成功: key=%s, value=%s\n", key, json);
                            } else {
                                System.err.println("发送失败: " + exception.getMessage());
                            }
                        });
                long sleepMs = 500 + RANDOM.nextInt(2500);
                TimeUnit.MILLISECONDS.sleep(sleepMs);
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static String generateBehaviorJson() throws Exception {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("user_id", getUserId());
        node.put("item_id", PRODUCT_IDS.get(RANDOM.nextInt(PRODUCT_IDS.size())));
        String action = selectAction();
        node.put("action", action);
        double amount = 0.0;
        if ("purchase".equals(action)) {
            amount = 10.0 + RANDOM.nextDouble() * 1990.0;
            amount = Math.round(amount * 100.0) / 100.0;
        }
        node.put("amount", amount);
        return MAPPER.writeValueAsString(node);
    }

    private static synchronized String getUserId() {
        if (RANDOM.nextDouble() < USE_EXISTING_USER_PROB && !userPool.isEmpty()) {
            return userPool.get(RANDOM.nextInt(userPool.size()));
        } else {
            String newUser = "u_" + (nextUserIdNum++);
            if (userPool.size() >= USER_POOL_SIZE) {
                userPool.remove(RANDOM.nextInt(userPool.size()));
            }
            userPool.add(newUser);
            return newUser;
        }
    }

    private static String selectAction() {
        int rand = RANDOM.nextInt(100);
        int cum = 0;
        for (int i = 0; i < ACTIONS.length; i++) {
            cum += ACTION_PROBS[i];
            if (rand < cum) return ACTIONS[i];
        }
        return "click";
    }

    private static String extractUserId(String json) {
        int start = json.indexOf("\"user_id\":\"") + 11;
        int end = json.indexOf("\"", start);
        return (start > 11 && end > start) ? json.substring(start, end) : "unknown";
    }
}