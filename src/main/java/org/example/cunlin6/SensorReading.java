package org.example.cunlin6;

public class SensorReading {

    private String sensorId;
    private Long ts;
    private String dateTime;
    private Double temperature;

    public SensorReading() {
    }

    public SensorReading(String sensorId, Long ts, String dateTime, Double temperature) {
        this.sensorId = sensorId;
        this.ts = ts;
        this.dateTime = dateTime;
        this.temperature = temperature;
    }

    /**
     * 直接把一行 socket 输入解析成对象
     * 格式：sensor_1,1617865480000,2021-04-08 15:04:40,15.4
     */
    public SensorReading(String line) {
        String[] arr = line.split(",");
        if (arr.length != 4) {
            throw new RuntimeException("输入数据格式错误，应为：sensorId,timestamp,datetime,temperature，实际：" + line);
        }
        this.sensorId = arr[0].trim();
        this.ts = Long.parseLong(arr[1].trim());
        this.dateTime = arr[2].trim();
        this.temperature = Double.parseDouble(arr[3].trim());
    }

    public String getSensorId() {
        return sensorId;
    }

    public void setSensorId(String sensorId) {
        this.sensorId = sensorId;
    }

    public Long getTs() {
        return ts;
    }

    public void setTs(Long ts) {
        this.ts = ts;
    }

    public String getDateTime() {
        return dateTime;
    }

    public void setDateTime(String dateTime) {
        this.dateTime = dateTime;
    }

    public Double getTemperature() {
        return temperature;
    }

    public void setTemperature(Double temperature) {
        this.temperature = temperature;
    }

    @Override
    public String toString() {
        return "SensorReading{" +
                "sensorId='" + sensorId + '\'' +
                ", ts=" + ts +
                ", dateTime='" + dateTime + '\'' +
                ", temperature=" + temperature +
                '}';
    }
}