package org.example.taxi;

/**
 * M-08 供应商服务效率对比结果类
 */
public class VendorEfficiencyMetric {

    private String windowStart;
    private String windowEnd;
    private String vendorId;
    private long orderCount;
    private double avgDurationMin;
    private double avgPassenger;
    private double storeFwdRate;

    private double orderScore;
    private double durationScore;
    private double passengerScore;
    private double stableScore;

    public VendorEfficiencyMetric() {
    }

    public VendorEfficiencyMetric(String windowStart,
                                  String windowEnd,
                                  String vendorId,
                                  long orderCount,
                                  double avgDurationMin,
                                  double avgPassenger,
                                  double storeFwdRate,
                                  double orderScore,
                                  double durationScore,
                                  double passengerScore,
                                  double stableScore) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.vendorId = vendorId;
        this.orderCount = orderCount;
        this.avgDurationMin = avgDurationMin;
        this.avgPassenger = avgPassenger;
        this.storeFwdRate = storeFwdRate;
        this.orderScore = orderScore;
        this.durationScore = durationScore;
        this.passengerScore = passengerScore;
        this.stableScore = stableScore;
    }

    public String getWindowStart() {
        return windowStart;
    }

    public String getWindowEnd() {
        return windowEnd;
    }

    public String getVendorId() {
        return vendorId;
    }

    public long getOrderCount() {
        return orderCount;
    }

    public double getAvgDurationMin() {
        return avgDurationMin;
    }

    public double getAvgPassenger() {
        return avgPassenger;
    }

    public double getStoreFwdRate() {
        return storeFwdRate;
    }

    public double getOrderScore() {
        return orderScore;
    }

    public double getDurationScore() {
        return durationScore;
    }

    public double getPassengerScore() {
        return passengerScore;
    }

    public double getStableScore() {
        return stableScore;
    }

    @Override
    public String toString() {
        return "VendorEfficiencyMetric{" +
                "windowStart='" + windowStart + '\'' +
                ", windowEnd='" + windowEnd + '\'' +
                ", vendorId='" + vendorId + '\'' +
                ", orderCount=" + orderCount +
                ", avgDurationMin=" + avgDurationMin +
                ", avgPassenger=" + avgPassenger +
                ", storeFwdRate=" + storeFwdRate +
                ", orderScore=" + orderScore +
                ", durationScore=" + durationScore +
                ", passengerScore=" + passengerScore +
                ", stableScore=" + stableScore +
                '}';
    }
}