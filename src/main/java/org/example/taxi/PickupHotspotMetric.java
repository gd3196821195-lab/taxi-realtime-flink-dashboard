package org.example.taxi;

/**
 * M-04 上车热点空间分布结果类
 */
public class PickupHotspotMetric {

    private String windowStart;
    private String windowEnd;
    private String gridId;
    private double centerLon;
    private double centerLat;
    private long pickupCount;
    private String hotLevel;

    public PickupHotspotMetric() {
    }

    public PickupHotspotMetric(String windowStart,
                               String windowEnd,
                               String gridId,
                               double centerLon,
                               double centerLat,
                               long pickupCount,
                               String hotLevel) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.gridId = gridId;
        this.centerLon = centerLon;
        this.centerLat = centerLat;
        this.pickupCount = pickupCount;
        this.hotLevel = hotLevel;
    }

    public String getWindowStart() {
        return windowStart;
    }

    public String getWindowEnd() {
        return windowEnd;
    }

    public String getGridId() {
        return gridId;
    }

    public double getCenterLon() {
        return centerLon;
    }

    public double getCenterLat() {
        return centerLat;
    }

    public long getPickupCount() {
        return pickupCount;
    }

    public String getHotLevel() {
        return hotLevel;
    }

    @Override
    public String toString() {
        return "PickupHotspotMetric{" +
                "windowStart='" + windowStart + '\'' +
                ", windowEnd='" + windowEnd + '\'' +
                ", gridId='" + gridId + '\'' +
                ", centerLon=" + centerLon +
                ", centerLat=" + centerLat +
                ", pickupCount=" + pickupCount +
                ", hotLevel='" + hotLevel + '\'' +
                '}';
    }
}