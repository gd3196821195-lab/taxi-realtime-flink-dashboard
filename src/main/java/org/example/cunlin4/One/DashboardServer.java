package org.example.cunlin4.One;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.ArrayList;
import java.util.List;

public class DashboardServer {

    private static final String JDBC_URL =
            "jdbc:mysql://192.168.100.129:3306/flink_practice?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&characterEncoding=UTF-8";
    private static final String JDBC_USER = "root";
    private static final String JDBC_PASSWORD = "root";

    public static void main(String[] args) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress(8088), 0);

        server.createContext("/api/clickCount", exchange -> {
            try {
                String json = getClickCountJson();
                sendJson(exchange, json);
            } catch (Exception e) {
                e.printStackTrace();
                sendError(exchange, e);
            }
        });

        server.createContext("/api/revenue", exchange -> {
            try {
                String json = getRevenueJson();
                sendJson(exchange, json);
            } catch (Exception e) {
                e.printStackTrace();
                sendError(exchange, e);
            }
        });

        server.createContext("/api/conversion", exchange -> {
            try {
                String json = getConversionJson();
                sendJson(exchange, json);
            } catch (Exception e) {
                e.printStackTrace();
                sendError(exchange, e);
            }
        });

        server.createContext("/api/hotProducts", exchange -> {
            try {
                String json = getHotProductsJson();
                sendJson(exchange, json);
            } catch (Exception e) {
                e.printStackTrace();
                sendError(exchange, e);
            }
        });

        server.start();
        System.out.println("DashboardServer 已启动: http://localhost:8088");
    }

    private static Connection getConn() throws Exception {
        Class.forName("com.mysql.cj.jdbc.Driver");
        return DriverManager.getConnection(JDBC_URL, JDBC_USER, JDBC_PASSWORD);
    }

    private static void sendJson(HttpExchange exchange, String json) throws Exception {
        exchange.getResponseHeaders().add("Content-Type", "application/json; charset=UTF-8");
        exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void sendError(HttpExchange exchange, Exception e) {
        try {
            exchange.getResponseHeaders().add("Content-Type", "application/json; charset=UTF-8");
            exchange.getResponseHeaders().add("Access-Control-Allow-Origin", "*");
            String msg = "{\"error\":\"" + e.getMessage().replace("\"", "'") + "\"}";
            byte[] bytes = msg.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(500, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        } catch (Exception ignored) {
        }
    }

    private static String getClickCountJson() {
        String sql = "SELECT item_name_cn, click_count FROM product_click_cnt ORDER BY window_end DESC, click_count DESC LIMIT 10";
        List<String> names = new ArrayList<>();
        List<Long> values = new ArrayList<>();

        try (Connection conn = getConn();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                names.add(rs.getString("item_name_cn"));
                values.add(rs.getLong("click_count"));
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "{\"names\":" + toJsonArray(names) + ",\"values\":" + toJsonArrayNum(values) + "}";
    }

    private static String getRevenueJson() {
        String sql = "SELECT total_amount FROM total_revenue WHERE id = 1";
        double total = 0;

        try (Connection conn = getConn();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            if (rs.next()) {
                total = rs.getDouble("total_amount");
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "{\"total\":" + total + "}";
    }

    private static String getConversionJson() {
        String sql = "SELECT item_name_cn, COUNT(*) AS cnt FROM click_to_purchase GROUP BY item_name_cn ORDER BY cnt DESC LIMIT 10";
        List<String> names = new ArrayList<>();
        List<Long> values = new ArrayList<>();

        try (Connection conn = getConn();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                names.add(rs.getString("item_name_cn"));
                values.add(rs.getLong("cnt"));
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "{\"names\":" + toJsonArray(names) + ",\"values\":" + toJsonArrayNum(values) + "}";
    }

    private static String getHotProductsJson() {
        String sql = "SELECT rank_num, item_name_cn, click_count FROM hot_products ORDER BY window_end DESC, rank_num ASC LIMIT 3";
        List<String> names = new ArrayList<>();
        List<Long> values = new ArrayList<>();

        try (Connection conn = getConn();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                names.add("Top" + rs.getInt("rank_num") + "-" + rs.getString("item_name_cn"));
                values.add(rs.getLong("click_count"));
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

        return "{\"names\":" + toJsonArray(names) + ",\"values\":" + toJsonArrayNum(values) + "}";
    }

    private static String toJsonArray(List<String> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            sb.append("\"").append(list.get(i)).append("\"");
            if (i < list.size() - 1) {
                sb.append(",");
            }
        }
        sb.append("]");
        return sb.toString();
    }

    private static String toJsonArrayNum(List<Long> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            sb.append(list.get(i));
            if (i < list.size() - 1) {
                sb.append(",");
            }
        }
        sb.append("]");
        return sb.toString();
    }
}