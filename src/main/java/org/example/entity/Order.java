package org.example.entity;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * @Title: Order
 * @Author yuxiang
 * @Date 2026/3/29 19:26
 * @description: 订单类
 */
@AllArgsConstructor
@NoArgsConstructor
@Data
public class Order implements Serializable {
    private String orderId;
    private int userId;
    private int productId;
    private int quantity;
    private double price;
    private long timestamp;
}