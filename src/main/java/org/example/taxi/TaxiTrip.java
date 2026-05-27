package org.example.taxi;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/**
 * 纽约出租车订单实体类
 * 对应 train.csv / test.csv 中的一行数据
 */
public class TaxiTrip {

    private String id;
    private int vendorId;
    private long pickupTimestamp;
    private long dropoffTimestamp;
    private int passengerCount;
    private double pickupLongitude;
    private double pickupLatitude;
    private double dropoffLongitude;
    private double dropoffLatitude;
    private String storeAndFwdFlag;
    private long tripDuration;

    private static final DateTimeFormatter FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    public static TaxiTrip fromCsv(String line) {
        if (line == null || line.trim().isEmpty()) {
            return null;
        }

        String[] arr = line.split(",", -1);

        if (arr.length < 11) {
            return null;
        }

        if ("id".equalsIgnoreCase(arr[0].trim())) {
            return null;
        }

        TaxiTrip trip = new TaxiTrip();

        trip.id = arr[0].trim();
        trip.vendorId = Integer.parseInt(arr[1].trim());
        trip.pickupTimestamp = parseTime(arr[2].trim());
        trip.dropoffTimestamp = parseTime(arr[3].trim());
        trip.passengerCount = Integer.parseInt(arr[4].trim());
        trip.pickupLongitude = Double.parseDouble(arr[5].trim());
        trip.pickupLatitude = Double.parseDouble(arr[6].trim());
        trip.dropoffLongitude = Double.parseDouble(arr[7].trim());
        trip.dropoffLatitude = Double.parseDouble(arr[8].trim());
        trip.storeAndFwdFlag = arr[9].trim();
        trip.tripDuration = Long.parseLong(arr[10].trim());

        return trip;
    }

    private static long parseTime(String time) {
        LocalDateTime dateTime = LocalDateTime.parse(time, FORMATTER);
        return dateTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    /**
     * 数据清洗规则：
     * 1. 乘客数必须合理
     * 2. 行程时长必须大于0，且不超过24小时
     * 3. 经纬度限制在纽约及周边合理范围内
     */
    public boolean isValid() {
        return passengerCount > 0
                && passengerCount <= 8
                && tripDuration > 0
                && tripDuration <= 86400
                && pickupLongitude >= -75
                && pickupLongitude <= -72
                && pickupLatitude >= 40
                && pickupLatitude <= 42
                && dropoffLongitude >= -75
                && dropoffLongitude <= -72
                && dropoffLatitude >= 40
                && dropoffLatitude <= 42;
    }

    public String getId() {
        return id;
    }

    public int getVendorId() {
        return vendorId;
    }

    public long getPickupTimestamp() {
        return pickupTimestamp;
    }

    public long getDropoffTimestamp() {
        return dropoffTimestamp;
    }

    public int getPassengerCount() {
        return passengerCount;
    }

    public double getPickupLongitude() {
        return pickupLongitude;
    }

    public double getPickupLatitude() {
        return pickupLatitude;
    }

    public double getDropoffLongitude() {
        return dropoffLongitude;
    }

    public double getDropoffLatitude() {
        return dropoffLatitude;
    }

    public String getStoreAndFwdFlag() {
        return storeAndFwdFlag;
    }

    public long getTripDuration() {
        return tripDuration;
    }
}