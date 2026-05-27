package org.example.taxi;

/**
 * 区域映射工具类
 * 根据纽约出租车上下车经纬度，将订单映射到业务区域。
 *
 * 说明：
 * 这里采用经纬度范围粗略划分，适合课程大作业展示 OD 流向。
 * 后续大屏可以根据 from_zone -> to_zone 绘制 Sankey 图或流向图。
 */
public class ZoneUtil {

    public static String getZone(double lon, double lat) {

        // JFK机场附近
        if (lon >= -73.90 && lon <= -73.70 && lat >= 40.55 && lat <= 40.70) {
            return "JFK机场区域";
        }

        // 拉瓜迪亚机场附近
        if (lon >= -73.95 && lon <= -73.80 && lat >= 40.73 && lat <= 40.82) {
            return "拉瓜迪亚机场区域";
        }

        // 曼哈顿中城
        if (lon >= -74.02 && lon <= -73.95 && lat >= 40.73 && lat <= 40.78) {
            return "曼哈顿中城";
        }

        // 曼哈顿下城
        if (lon >= -74.03 && lon <= -73.97 && lat >= 40.68 && lat < 40.73) {
            return "曼哈顿下城";
        }

        // 曼哈顿上城
        if (lon >= -73.99 && lon <= -73.93 && lat > 40.78 && lat <= 40.88) {
            return "曼哈顿上城";
        }

        // 布鲁克林
        if (lon >= -74.05 && lon <= -73.85 && lat >= 40.57 && lat <= 40.72) {
            return "布鲁克林";
        }

        // 皇后区
        if (lon >= -73.95 && lon <= -73.70 && lat >= 40.68 && lat <= 40.82) {
            return "皇后区";
        }

        // 新泽西及周边
        if (lon >= -74.25 && lon < -74.03 && lat >= 40.65 && lat <= 40.85) {
            return "新泽西周边";
        }

        return "其他区域";
    }
}