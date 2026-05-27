package org.example.taxi;

/**
 * 经纬度网格工具类
 * 用于将 pickup_longitude / pickup_latitude 映射为固定空间网格
 */
public class GridUtil {

    /**
     * 网格大小：
     * 0.01 度大约接近 1km 左右，适合课程大作业展示热点分布
     */
    public static final double GRID_SIZE = 0.01;

    public static String toGridId(double lon, double lat) {
        int lonIndex = (int) Math.floor(lon / GRID_SIZE);
        int latIndex = (int) Math.floor(lat / GRID_SIZE);
        return lonIndex + "_" + latIndex;
    }

    public static double getCenterLon(String gridId) {
        String[] arr = gridId.split("_");
        int lonIndex = Integer.parseInt(arr[0]);
        return round((lonIndex + 0.5) * GRID_SIZE);
    }

    public static double getCenterLat(String gridId) {
        String[] arr = gridId.split("_");
        int latIndex = Integer.parseInt(arr[1]);
        return round((latIndex + 0.5) * GRID_SIZE);
    }

    private static double round(double value) {
        return Math.round(value * 1000000.0) / 1000000.0;
    }
}