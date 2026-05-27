package org.example.cunlin2;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * @Title: ProductAvgPrice
 * @Author yuxiang
 * @Date 2026/3/29 20:02
 * @description: 平均价格
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class ProductAvgPrice implements Serializable {
    public int productId;
    public double avgPrice;

    @Override
    public String toString() {
        return String.format("Product{id=%d, avgPrice=%.2f}", productId, avgPrice);
    }
}