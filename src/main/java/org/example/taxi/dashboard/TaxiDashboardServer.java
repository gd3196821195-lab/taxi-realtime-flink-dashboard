package org.example.taxi.dashboard;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.ArrayList;
import java.util.List;

public class TaxiDashboardServer {

    private static final int PORT = 8090;

    private static final String MYSQL_URL =
            "jdbc:mysql://192.168.100.129:3306/taxi_realtime"
                    + "?useUnicode=true"
                    + "&characterEncoding=utf8"
                    + "&serverTimezone=Asia/Shanghai"
                    + "&useSSL=false"
                    + "&allowPublicKeyRetrieval=true";

    private static final String MYSQL_USER = "taxi";
    private static final String MYSQL_PASSWORD = "123456";

    public static void main(String[] args) throws Exception {
        Class.forName("com.mysql.cj.jdbc.Driver");

        HttpServer server = HttpServer.create(new InetSocketAddress(PORT), 0);

        server.createContext("/api/summary", exchange -> writeJson(exchange, querySummary()));
        server.createContext("/api/five-min", exchange -> writeJson(exchange, queryFiveMin()));
        server.createContext("/api/hotspot", exchange -> writeJson(exchange, queryHotspot()));
        server.createContext("/api/od-flow", exchange -> writeJson(exchange, queryOdFlow()));
        server.createContext("/api/passenger", exchange -> writeJson(exchange, queryPassenger()));
        server.createContext("/api/alerts", exchange -> writeJson(exchange, queryAlerts()));
        server.createContext("/api/vendor", exchange -> writeJson(exchange, queryVendor()));

        server.start();

        System.out.println("纽约出租车大屏 API 服务已启动");
        System.out.println("API 地址：http://localhost:" + PORT);
        System.out.println("测试地址：http://localhost:" + PORT + "/api/summary");
    }

    private static Connection getConnection() throws SQLException {
        return DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD);
    }

    private static void writeJson(com.sun.net.httpserver.HttpExchange exchange, String json) throws java.io.IOException {
        Headers headers = exchange.getResponseHeaders();
        headers.add("Content-Type", "application/json;charset=UTF-8");
        headers.add("Access-Control-Allow-Origin", "*");
        headers.add("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
        headers.add("Access-Control-Allow-Headers", "Content-Type");

        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, bytes.length);

        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String querySummary() {
        String sql = "SELECT window_start, window_end, order_count, avg_duration_min, passenger_sum " +
                "FROM ads_5min_order_duration ORDER BY window_end DESC LIMIT 1";

        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            if (rs.next()) {
                return "{"
                        + "\"windowStart\":\"" + esc(rs.getString("window_start")) + "\","
                        + "\"windowEnd\":\"" + esc(rs.getString("window_end")) + "\","
                        + "\"orderCount\":" + rs.getLong("order_count") + ","
                        + "\"avgDurationMin\":" + rs.getDouble("avg_duration_min") + ","
                        + "\"passengerSum\":" + rs.getLong("passenger_sum") + ","
                        + "\"status\":\"运行正常\""
                        + "}";
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "{\"windowStart\":\"-\",\"windowEnd\":\"-\",\"orderCount\":0,\"avgDurationMin\":0,\"passengerSum\":0,\"status\":\"暂无数据\"}";
    }

    private static String queryFiveMin() {
        String sql = "SELECT * FROM (" +
                "SELECT window_end, order_count, avg_duration_min, passenger_sum " +
                "FROM ads_5min_order_duration ORDER BY window_end DESC LIMIT 30" +
                ") t ORDER BY window_end ASC";

        List<String> list = new ArrayList<>();

        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                list.add("{"
                        + "\"time\":\"" + esc(rs.getString("window_end")) + "\","
                        + "\"orderCount\":" + rs.getLong("order_count") + ","
                        + "\"avgDurationMin\":" + rs.getDouble("avg_duration_min") + ","
                        + "\"passengerSum\":" + rs.getLong("passenger_sum")
                        + "}");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "[" + String.join(",", list) + "]";
    }

    private static String queryHotspot() {
        String sql = "SELECT center_lon, center_lat, SUM(pickup_count) AS total_pickup " +
                "FROM ads_pickup_hotspot " +
                "GROUP BY center_lon, center_lat " +
                "ORDER BY total_pickup DESC LIMIT 100";

        List<String> list = new ArrayList<>();

        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                list.add("{"
                        + "\"lon\":" + rs.getDouble("center_lon") + ","
                        + "\"lat\":" + rs.getDouble("center_lat") + ","
                        + "\"count\":" + rs.getLong("total_pickup")
                        + "}");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "[" + String.join(",", list) + "]";
    }

    private static String queryOdFlow() {
        String sql = "SELECT from_zone, to_zone, SUM(order_count) AS total_order " +
                "FROM ads_od_flow_top " +
                "GROUP BY from_zone, to_zone " +
                "ORDER BY total_order DESC LIMIT 15";

        List<String> list = new ArrayList<>();

        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                list.add("{"
                        + "\"from\":\"" + esc(rs.getString("from_zone")) + "\","
                        + "\"to\":\"" + esc(rs.getString("to_zone")) + "\","
                        + "\"value\":" + rs.getLong("total_order")
                        + "}");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "[" + String.join(",", list) + "]";
    }

    private static String queryPassenger() {
        String sql = "SELECT passenger_bucket, SUM(order_count) AS total_order " +
                "FROM ads_passenger_structure " +
                "GROUP BY passenger_bucket " +
                "ORDER BY FIELD(passenger_bucket, '1人','2人','3人','4人','5人及以上')";

        List<String> list = new ArrayList<>();

        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                list.add("{"
                        + "\"bucket\":\"" + esc(rs.getString("passenger_bucket")) + "\","
                        + "\"value\":" + rs.getLong("total_order")
                        + "}");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "[" + String.join(",", list) + "]";
    }

    private static String queryAlerts() {
        String sql = "SELECT id, pickup_time, duration_min, distance_km, speed_kmh, alert_level, alert_reason " +
                "FROM ads_long_duration_alert " +
                "ORDER BY duration_min DESC LIMIT 30";

        List<String> list = new ArrayList<>();

        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                list.add("{"
                        + "\"id\":\"" + esc(rs.getString("id")) + "\","
                        + "\"pickupTime\":\"" + esc(rs.getString("pickup_time")) + "\","
                        + "\"durationMin\":" + rs.getDouble("duration_min") + ","
                        + "\"distanceKm\":" + rs.getDouble("distance_km") + ","
                        + "\"speedKmh\":" + rs.getDouble("speed_kmh") + ","
                        + "\"level\":\"" + esc(rs.getString("alert_level")) + "\","
                        + "\"reason\":\"" + esc(rs.getString("alert_reason")) + "\""
                        + "}");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "[" + String.join(",", list) + "]";
    }

    private static String queryVendor() {
        String sql = "SELECT vendor_id, " +
                "ROUND(AVG(order_score),2) AS order_score, " +
                "ROUND(AVG(duration_score),2) AS duration_score, " +
                "ROUND(AVG(passenger_score),2) AS passenger_score, " +
                "ROUND(AVG(stable_score),2) AS stable_score, " +
                "SUM(order_count) AS total_order " +
                "FROM ads_vendor_efficiency " +
                "GROUP BY vendor_id " +
                "ORDER BY vendor_id";

        List<String> list = new ArrayList<>();

        try (Connection conn = getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                list.add("{"
                        + "\"vendorId\":\"" + esc(rs.getString("vendor_id")) + "\","
                        + "\"orderScore\":" + rs.getDouble("order_score") + ","
                        + "\"durationScore\":" + rs.getDouble("duration_score") + ","
                        + "\"passengerScore\":" + rs.getDouble("passenger_score") + ","
                        + "\"stableScore\":" + rs.getDouble("stable_score") + ","
                        + "\"totalOrder\":" + rs.getLong("total_order")
                        + "}");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "[" + String.join(",", list) + "]";
    }

    private static String esc(String s) {
        if (s == null) {
            return "";
        }
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "")
                .replace("\r", "");
    }
}