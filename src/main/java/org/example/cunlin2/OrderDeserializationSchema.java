package org.example.cunlin2;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.entity.Order;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;

/**
 * @Title: OrderDeserializationSchema
 * @Author yuxiang
 * @Date 2026/3/29 19:25
 * @description: 自定义反序列化
 */
public class OrderDeserializationSchema implements KafkaRecordDeserializationSchema<Order> {

    private static final long serialVersionUID = 1L;
    private transient ObjectMapper objectMapper;

    private ObjectMapper getMapper() {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper;
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Order> out) throws IOException {
        byte[] valueBytes = record.value();
        if (valueBytes == null) {
            return;
        }
        Order order = getMapper().readValue(valueBytes, Order.class);
        out.collect(order);
    }

    @Override
    public TypeInformation<Order> getProducedType() {
        return TypeInformation.of(Order.class);
    }
}