package org.example.taxi;

/**
 * M-05 上下车 OD 流向统计结果类
 */
public class OdFlowMetric {

    private String windowStart;
    private String windowEnd;
    private String fromZone;
    private String toZone;
    private long orderCount;

    public OdFlowMetric() {
    }

    public OdFlowMetric(String windowStart,
                        String windowEnd,
                        String fromZone,
                        String toZone,
                        long orderCount) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.fromZone = fromZone;
        this.toZone = toZone;
        this.orderCount = orderCount;
    }

    public String getWindowStart() {
        return windowStart;
    }

    public String getWindowEnd() {
        return windowEnd;
    }

    public String getFromZone() {
        return fromZone;
    }

    public String getToZone() {
        return toZone;
    }

    public long getOrderCount() {
        return orderCount;
    }

    @Override
    public String toString() {
        return "OdFlowMetric{" +
                "windowStart='" + windowStart + '\'' +
                ", windowEnd='" + windowEnd + '\'' +
                ", fromZone='" + fromZone + '\'' +
                ", toZone='" + toZone + '\'' +
                ", orderCount=" + orderCount +
                '}';
    }
}