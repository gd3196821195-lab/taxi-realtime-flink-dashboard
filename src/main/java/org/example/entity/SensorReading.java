package org.example.entity;

public class SensorReading {
    private String id;
    private Long ts;
    private Double vc;

    public SensorReading() {
    }

    public SensorReading(String line) {
        String[] arr = line.split(",");
        this.id = arr[0];
        this.ts = Long.parseLong(arr[1]);
        this.vc = Double.parseDouble(arr[2]);
    }

    public SensorReading(String id, Long ts, Double vc) {
        this.id = id;
        this.ts = ts;
        this.vc = vc;
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public Long getTs() {
        return ts;
    }

    public void setTs(Long ts) {
        this.ts = ts;
    }

    public Double getVc() {
        return vc;
    }

    public void setVc(Double vc) {
        this.vc = vc;
    }

    @Override
    public String toString() {
        return "SensorReading{" +
                "id='" + id + '\'' +
                ", ts=" + ts +
                ", vc=" + vc +
                '}';
    }
}