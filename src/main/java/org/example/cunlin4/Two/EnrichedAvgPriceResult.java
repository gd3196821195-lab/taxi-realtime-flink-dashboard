package org.example.cunlin4.Two;

public class EnrichedAvgPriceResult {
    private String windowStart;
    private String windowEnd;
    private int itemId;
    private double avgPrice;
    private String productName;
    private String brand;
    private String category;

    public EnrichedAvgPriceResult() {
    }
    public String toJsonString() {
        return "{"
                + "\"windowStart\":\"" + windowStart + "\","
                + "\"windowEnd\":\"" + windowEnd + "\","
                + "\"itemId\":" + itemId + ","
                + "\"avgPrice\":" + avgPrice + ","
                + "\"productName\":\"" + productName + "\","
                + "\"brand\":\"" + brand + "\","
                + "\"category\":\"" + category + "\""
                + "}";
    }
    public EnrichedAvgPriceResult(String windowStart, String windowEnd, int itemId,
                                  double avgPrice, String productName, String brand, String category) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.itemId = itemId;
        this.avgPrice = avgPrice;
        this.productName = productName;
        this.brand = brand;
        this.category = category;
    }

    public String getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(String windowStart) {
        this.windowStart = windowStart;
    }

    public String getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(String windowEnd) {
        this.windowEnd = windowEnd;
    }

    public int getItemId() {
        return itemId;
    }

    public void setItemId(int itemId) {
        this.itemId = itemId;
    }

    public double getAvgPrice() {
        return avgPrice;
    }

    public void setAvgPrice(double avgPrice) {
        this.avgPrice = avgPrice;
    }

    public String getProductName() {
        return productName;
    }

    public void setProductName(String productName) {
        this.productName = productName;
    }

    public String getBrand() {
        return brand;
    }

    public void setBrand(String brand) {
        this.brand = brand;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    @Override
    public String toString() {
        return "EnrichedAvgPriceResult{" +
                "windowStart='" + windowStart + '\'' +
                ", windowEnd='" + windowEnd + '\'' +
                ", itemId=" + itemId +
                ", avgPrice=" + avgPrice +
                ", productName='" + productName + '\'' +
                ", brand='" + brand + '\'' +
                ", category='" + category + '\'' +
                '}';
    }
}