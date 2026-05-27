package org.example.taxi;

/**
 * M-06 乘客数结构与时段变化结果类
 */
public class PassengerStructureMetric {

    private String windowStart;
    private String windowEnd;
    private String passengerBucket;
    private long orderCount;
    private double rate;

    public PassengerStructureMetric() {
    }

    public PassengerStructureMetric(String windowStart,
                                    String windowEnd,
                                    String passengerBucket,
                                    long orderCount,
                                    double rate) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.passengerBucket = passengerBucket;
        this.orderCount = orderCount;
        this.rate = rate;
    }

    public String getWindowStart() {
        return windowStart;
    }

    public String getWindowEnd() {
        return windowEnd;
    }

    public String getPassengerBucket() {
        return passengerBucket;
    }

    public long getOrderCount() {
        return orderCount;
    }

    public double getRate() {
        return rate;
    }

    @Override
    public String toString() {
        return "PassengerStructureMetric{" +
                "windowStart='" + windowStart + '\'' +
                ", windowEnd='" + windowEnd + '\'' +
                ", passengerBucket='" + passengerBucket + '\'' +
                ", orderCount=" + orderCount +
                ", rate=" + rate +
                '}';
    }
}