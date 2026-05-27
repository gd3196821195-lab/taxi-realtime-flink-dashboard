package org.example.entity;

import lombok.AllArgsConstructor;

/**
 * @Title: OrderWithTimeStr
 * @Author yuxiang
 * @Date 2026/3/29 19:59
 * @description: 转化时间的order
 */
@AllArgsConstructor
public class OrderWithTimeStr extends Order {
    private String timeStr;

    public OrderWithTimeStr(Order order, String timeStr) {
        this.setOrderId(order.getOrderId());
        this.setUserId(order.getUserId());
        this.setProductId(order.getProductId());
        this.setQuantity(order.getQuantity());
        this.setPrice(order.getPrice());
        this.setTimestamp(order.getTimestamp());
        this.timeStr = timeStr;
    }

    public String getTimeStr() {
        return timeStr;
    }

    public void setTimeStr(String timeStr) {
        this.timeStr = timeStr;
    }
}