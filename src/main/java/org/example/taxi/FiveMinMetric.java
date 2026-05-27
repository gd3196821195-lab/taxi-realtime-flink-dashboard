package org.example.taxi;

/**
 * M-03 指标结果类：
 * 5分钟出租车订单量与平均行程时长
 */
public class FiveMinMetric {

    private String windowStart;
    private String windowEnd;
    private long orderCount;
    private double avgDurationMin;
    private long passengerSum;

    public FiveMinMetric() {
    }

    public FiveMinMetric(String windowStart,
                         String windowEnd,
                         long orderCount,
                         double avgDurationMin,
                         long passengerSum) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.orderCount = orderCount;
        this.avgDurationMin = avgDurationMin;
        this.passengerSum = passengerSum;
    }

    public String getWindowStart() {
        return windowStart;
    }

    public String getWindowEnd() {
        return windowEnd;
    }

    public long getOrderCount() {
        return orderCount;
    }

    public double getAvgDurationMin() {
        return avgDurationMin;
    }

    public long getPassengerSum() {
        return passengerSum;
    }

    public String toJson() {
        return "{"
                + "\"windowStart\":\"" + windowStart + "\","
                + "\"windowEnd\":\"" + windowEnd + "\","
                + "\"orderCount\":" + orderCount + ","
                + "\"avgDurationMin\":" + avgDurationMin + ","
                + "\"passengerSum\":" + passengerSum
                + "}";
    }

    @Override
    public String toString() {
        return "FiveMinMetric{" +
                "windowStart='" + windowStart + '\'' +
                ", windowEnd='" + windowEnd + '\'' +
                ", orderCount=" + orderCount +
                ", avgDurationMin=" + avgDurationMin +
                ", passengerSum=" + passengerSum +
                '}';
    }
}