package org.example.cunlin4.One;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Properties;

public class Task2ClickCountJob {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "192.168.100.129:9092");
        props.setProperty("group.id", "task2-click-group");
        props.setProperty("auto.offset.reset", "latest");

        DataStream<String> stream = env.addSource(
                new FlinkKafkaConsumer<>("test1", new SimpleStringSchema(), props)
        );

        DataStream<Tuple4<String, String, String, Long>> result = stream
                .map(line -> {
                    JSONObject obj = JSON.parseObject(line);
                    String action = obj.getString("action");
                    String itemId = obj.getString("item_id");

                    if ("click".equals(action) && itemId != null && itemId.matches("i_[1-7]")) {
                        return Tuple4.of(itemId, "", "", 1L);
                    } else {
                        return Tuple4.of("invalid", "", "", 0L);
                    }
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.STRING, Types.LONG))
                .filter(t -> !"invalid".equals(t.f0))
                .keyBy(t -> t.f0)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(20)))
                .sum(3)
                .map(t -> {
                    String itemNameCn;
                    switch (t.f0) {
                        case "i_1":
                            itemNameCn = "智能手机";
                            break;
                        case "i_2":
                            itemNameCn = "笔记本电脑";
                            break;
                        case "i_3":
                            itemNameCn = "无线耳机";
                            break;
                        case "i_4":
                            itemNameCn = "智能手表";
                            break;
                        case "i_5":
                            itemNameCn = "平板电脑";
                            break;
                        case "i_6":
                            itemNameCn = "游戏机";
                            break;
                        case "i_7":
                            itemNameCn = "数码相机";
                            break;
                        default:
                            itemNameCn = "未知商品";
                    }

                    String now = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date());
                    return Tuple4.of(itemNameCn, now, now, t.f3);
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.STRING, Types.LONG));

        result.print("任务2结果");

        result.addSink(new MySQLSink());

        env.execute("Task2ClickCountJob");
    }

    public static class MySQLSink extends RichSinkFunction<Tuple4<String, String, String, Long>> {

        private Connection conn;
        private PreparedStatement ps;

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
            try {
                Class.forName("com.mysql.cj.jdbc.Driver");

                conn = DriverManager.getConnection(
                        "jdbc:mysql://192.168.100.129:3306/flink_practice" +
                                "?useSSL=false" +
                                "&serverTimezone=Asia/Shanghai" +
                                "&allowPublicKeyRetrieval=true" +
                                "&characterEncoding=UTF-8",
                        "root",
                        "root"
                );

                ps = conn.prepareStatement(
                        "REPLACE INTO product_click_cnt(item_name_cn, window_start, window_end, click_count) VALUES (?, ?, ?, ?)"
                );

                System.out.println("MySQL连接成功");
            } catch (Exception e) {
                System.out.println("MySQL连接失败");
                e.printStackTrace();
                throw e;
            }
        }

        @Override
        public void invoke(Tuple4<String, String, String, Long> value, Context context) throws Exception {
            ps.setString(1, value.f0);
            ps.setString(2, value.f1);
            ps.setString(3, value.f2);
            ps.setLong(4, value.f3);
            ps.executeUpdate();
        }

        @Override
        public void close() throws Exception {
            if (ps != null) {
                ps.close();
            }
            if (conn != null) {
                conn.close();
            }
        }
    }
}