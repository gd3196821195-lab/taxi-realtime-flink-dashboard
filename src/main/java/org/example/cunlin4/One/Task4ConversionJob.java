package org.example.cunlin4.One;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Properties;

public class Task4ConversionJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "192.168.100.129:9092");
        props.setProperty("group.id", "task4-conversion-realtime");
        props.setProperty("auto.offset.reset", "latest");

        DataStream<String> sourceStream = env.addSource(
                new FlinkKafkaConsumer<>("test1", new SimpleStringSchema(), props)
        );

        DataStream<UserActionEvent> eventStream = sourceStream
                .map(line -> {
                    JSONObject obj = JSON.parseObject(line);
                    return new UserActionEvent(
                            obj.getString("user_id"),
                            obj.getString("item_id"),
                            obj.getString("action"),
                            obj.getDouble("amount"),
                            System.currentTimeMillis()
                    );
                })
                .returns(UserActionEvent.class)
                .filter(e ->
                        e.getUserId() != null &&
                                e.getItemId() != null &&
                                e.getAction() != null
                );

        DataStream<ConversionResult> resultStream = eventStream
                .keyBy(e -> e.getUserId() + "_" + e.getItemId())
                .process(new ConversionProcessFunction());

        resultStream.print("任务4转化结果");
        resultStream.addSink(new ConversionMySQLSink());

        env.execute("Task4ConversionJob");
    }

    public static class ConversionProcessFunction extends KeyedProcessFunction<String, UserActionEvent, ConversionResult> {

        private ValueState<Long> clickTimeState;
        private ValueState<String> userIdState;
        private ValueState<String> itemIdState;

        @Override
        public void open(Configuration parameters) {
            clickTimeState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("clickTimeState", Long.class)
            );
            userIdState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("userIdState", String.class)
            );
            itemIdState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("itemIdState", String.class)
            );
        }

        @Override
        public void processElement(UserActionEvent value, Context ctx, Collector<ConversionResult> out) throws Exception {
            if ("click".equals(value.getAction())) {
                clickTimeState.update(value.getEventTime());
                userIdState.update(value.getUserId());
                itemIdState.update(value.getItemId());
                return;
            }

            if ("purchase".equals(value.getAction())) {
                Long clickTime = clickTimeState.value();
                String userId = userIdState.value();
                String itemId = itemIdState.value();

                if (clickTime != null && userId != null && itemId != null) {
                    long diffSec = (value.getEventTime() - clickTime) / 1000;

                    if (diffSec >= 0 && diffSec <= 600) {
                        out.collect(new ConversionResult(
                                userId,
                                itemIdToName(itemId),
                                formatTime(clickTime),
                                formatTime(value.getEventTime()),
                                diffSec
                        ));
                    }

                    clickTimeState.clear();
                    userIdState.clear();
                    itemIdState.clear();
                }
            }
        }
    }

    public static String itemIdToName(String itemId) {
        switch (itemId) {
            case "i_1": return "智能手机";
            case "i_2": return "笔记本电脑";
            case "i_3": return "无线耳机";
            case "i_4": return "智能手表";
            case "i_5": return "平板电脑";
            case "i_6": return "游戏机";
            case "i_7": return "数码相机";
            default: return "未知商品";
        }
    }

    public static String formatTime(long ts) {
        return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(ts));
    }

    public static class ConversionMySQLSink extends RichSinkFunction<ConversionResult> {
        private Connection conn;
        private PreparedStatement ps;

        @Override
        public void open(Configuration parameters) throws Exception {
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
                    "REPLACE INTO click_to_purchase(user_id, item_name_cn, click_time, purchase_time, time_diff_sec) VALUES (?, ?, ?, ?, ?)"
            );
            System.out.println("Task4 MySQL连接成功");
        }

        @Override
        public void invoke(ConversionResult value, Context context) throws Exception {
            ps.setString(1, value.getUserId());
            ps.setString(2, value.getItemNameCn());
            ps.setString(3, value.getClickTime());
            ps.setString(4, value.getPurchaseTime());
            ps.setLong(5, value.getTimeDiffSec());
            ps.executeUpdate();
        }

        @Override
        public void close() throws Exception {
            if (ps != null) ps.close();
            if (conn != null) conn.close();
        }
    }

    public static class UserActionEvent {
        private String userId;
        private String itemId;
        private String action;
        private Double amount;
        private long eventTime;

        public UserActionEvent() {}

        public UserActionEvent(String userId, String itemId, String action, Double amount, long eventTime) {
            this.userId = userId;
            this.itemId = itemId;
            this.action = action;
            this.amount = amount;
            this.eventTime = eventTime;
        }

        public String getUserId() { return userId; }
        public void setUserId(String userId) { this.userId = userId; }
        public String getItemId() { return itemId; }
        public void setItemId(String itemId) { this.itemId = itemId; }
        public String getAction() { return action; }
        public void setAction(String action) { this.action = action; }
        public Double getAmount() { return amount; }
        public void setAmount(Double amount) { this.amount = amount; }
        public long getEventTime() { return eventTime; }
        public void setEventTime(long eventTime) { this.eventTime = eventTime; }
    }

    public static class ConversionResult {
        private String userId;
        private String itemNameCn;
        private String clickTime;
        private String purchaseTime;
        private long timeDiffSec;

        public ConversionResult() {}

        public ConversionResult(String userId, String itemNameCn, String clickTime, String purchaseTime, long timeDiffSec) {
            this.userId = userId;
            this.itemNameCn = itemNameCn;
            this.clickTime = clickTime;
            this.purchaseTime = purchaseTime;
            this.timeDiffSec = timeDiffSec;
        }

        public String getUserId() { return userId; }
        public void setUserId(String userId) { this.userId = userId; }
        public String getItemNameCn() { return itemNameCn; }
        public void setItemNameCn(String itemNameCn) { this.itemNameCn = itemNameCn; }
        public String getClickTime() { return clickTime; }
        public void setClickTime(String clickTime) { this.clickTime = clickTime; }
        public String getPurchaseTime() { return purchaseTime; }
        public void setPurchaseTime(String purchaseTime) { this.purchaseTime = purchaseTime; }
        public long getTimeDiffSec() { return timeDiffSec; }
        public void setTimeDiffSec(long timeDiffSec) { this.timeDiffSec = timeDiffSec; }

        @Override
        public String toString() {
            return "ConversionResult{" +
                    "userId='" + userId + '\'' +
                    ", itemNameCn='" + itemNameCn + '\'' +
                    ", clickTime='" + clickTime + '\'' +
                    ", purchaseTime='" + purchaseTime + '\'' +
                    ", timeDiffSec=" + timeDiffSec +
                    '}';
        }
    }
}