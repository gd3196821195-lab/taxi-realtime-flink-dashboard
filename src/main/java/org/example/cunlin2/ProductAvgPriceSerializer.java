package org.example.cunlin2;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.serialization.SerializationSchema;

/**
 * @Title: ProductAvgPriceSerializer
 * @Author yuxiang
 * @Date 2026/3/29 20:08
 * @description: kafka序列化
 */
public class ProductAvgPriceSerializer implements SerializationSchema<ProductAvgPrice> {
    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public byte[] serialize(ProductAvgPrice element) {
        try {
            ObjectNode node = mapper.createObjectNode();
            node.put("productId", element.productId);
            node.put("avgPrice", element.avgPrice);
            node.put("timestamp", System.currentTimeMillis());
            return mapper.writeValueAsBytes(node);
        } catch (Exception e) {
            throw new RuntimeException("序列化失败", e);
        }
    }
}