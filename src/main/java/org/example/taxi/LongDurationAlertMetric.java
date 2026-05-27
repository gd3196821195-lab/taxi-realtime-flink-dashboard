package org.example.taxi;

/**
 * M-07 异常长时订单预警结果类
 */
public class LongDurationAlertMetric {

    private String id;
    private String pickupTime;
    private double durationMin;
    private double distanceKm;
    private double speedKmh;
    private double pickupLon;
    private double pickupLat;
    private double dropoffLon;
    private double dropoffLat;
    private String alertLevel;
    private String alertReason;

    public LongDurationAlertMetric() {
    }

    public LongDurationAlertMetric(String id,
                                   String pickupTime,
                                   double durationMin,
                                   double distanceKm,
                                   double speedKmh,
                                   double pickupLon,
                                   double pickupLat,
                                   double dropoffLon,
                                   double dropoffLat,
                                   String alertLevel,
                                   String alertReason) {
        this.id = id;
        this.pickupTime = pickupTime;
        this.durationMin = durationMin;
        this.distanceKm = distanceKm;
        this.speedKmh = speedKmh;
        this.pickupLon = pickupLon;
        this.pickupLat = pickupLat;
        this.dropoffLon = dropoffLon;
        this.dropoffLat = dropoffLat;
        this.alertLevel = alertLevel;
        this.alertReason = alertReason;
    }

    public String getId() {
        return id;
    }

    public String getPickupTime() {
        return pickupTime;
    }

    public double getDurationMin() {
        return durationMin;
    }

    public double getDistanceKm() {
        return distanceKm;
    }

    public double getSpeedKmh() {
        return speedKmh;
    }

    public double getPickupLon() {
        return pickupLon;
    }

    public double getPickupLat() {
        return pickupLat;
    }

    public double getDropoffLon() {
        return dropoffLon;
    }

    public double getDropoffLat() {
        return dropoffLat;
    }

    public String getAlertLevel() {
        return alertLevel;
    }

    public String getAlertReason() {
        return alertReason;
    }

    @Override
    public String toString() {
        return "LongDurationAlertMetric{" +
                "id='" + id + '\'' +
                ", pickupTime='" + pickupTime + '\'' +
                ", durationMin=" + durationMin +
                ", distanceKm=" + distanceKm +
                ", speedKmh=" + speedKmh +
                ", alertLevel='" + alertLevel + '\'' +
                ", alertReason='" + alertReason + '\'' +
                '}';
    }
}