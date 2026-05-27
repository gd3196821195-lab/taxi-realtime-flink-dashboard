package org.example.cunlin4.One;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Properties;

public class Task5Top3HotProductsJob {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "192.168.100.129:9092");
        props.setProperty("group.id", "task5-top3-group");
        props.setProperty("auto.offset.reset", "latest");

        DataStream<String> sourceStream = env.addSource(
                new FlinkKafkaConsumer<>("test1", new SimpleStringSchema(), props)
        );

        DataStream<ProductClickCount> countStream = sourceStream
                .map(line -> {
                    JSONObject obj = JSON.parseObject(line);
                    String action = obj.getString("action");
                    String itemId = obj.getString("item_id");

                    if ("click".equals(action) && itemId != null && itemId.matches("i_[1-7]")) {
                        return itemId;
                    } else {
                        return "invalid";
                    }
                })
                .returns(Types.STRING)
                .filter(itemId -> !"invalid".equals(itemId))
                .keyBy(itemId -> itemId)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(20)))
                .process(new CountWindowFunction());

        DataStream<HotProductResult> top3Stream = countStream
                .keyBy(ProductClickCount::getWindowEnd)
                .process(new Top3ProcessFunction());

        top3Stream.print("任务5热门商品Top3");
        top3Stream.addSink(new HotProductMySQLSink());

        env.execute("Task5Top3HotProductsJob");
    }

    public static class CountWindowFunction extends ProcessWindowFunction<String, ProductClickCount, String, TimeWindow> {
        @Override
        public void process(String itemId,
                            Context context,
                            Iterable<String> elements,
                            Collector<ProductClickCount> out) {

            long count = 0L;
            for (String ignored : elements) {
                count++;
            }

            String windowEnd = formatTime(context.window().getEnd());

            out.collect(new ProductClickCount(
                    itemId,
                    itemIdToName(itemId),
                    count,
                    windowEnd
            ));
        }
    }

    public static class Top3ProcessFunction extends KeyedProcessFunction<String, ProductClickCount, HotProductResult> {

        private ListState<ProductClickCount> listState;

        @Override
        public void open(Configuration parameters) {
            listState = getRuntimeContext().getListState(
                    new ListStateDescriptor<>("product-click-list", ProductClickCount.class)
            );
        }

        @Override
        public void processElement(ProductClickCount value,
                                   Context ctx,
                                   Collector<HotProductResult> out) throws Exception {
            listState.add(value);

            long triggerTime = parseTime(value.getWindowEnd()) + 1;
            ctx.timerService().registerProcessingTimeTimer(triggerTime);
        }

        @Override
        public void onTimer(long timestamp,
                            OnTimerContext ctx,
                            Collector<HotProductResult> out) throws Exception {

            List<ProductClickCount> allProducts = new ArrayList<>();
            for (ProductClickCount p : listState.get()) {
                allProducts.add(p);
            }

            allProducts.sort((a, b) -> Long.compare(b.getClickCount(), a.getClickCount()));

            int topSize = Math.min(3, allProducts.size());
            for (int i = 0; i < topSize; i++) {
                ProductClickCount p = allProducts.get(i);
                out.collect(new HotProductResult(
                        p.getWindowEnd(),
                        i + 1,
                        p.getItemNameCn(),
                        p.getClickCount()
                ));
            }

            listState.clear();
        }
    }

    public static class HotProductMySQLSink extends RichSinkFunction<HotProductResult> {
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
                    "REPLACE INTO hot_products(window_end, rank_num, item_name_cn, click_count) VALUES (?, ?, ?, ?)"
            );

            System.out.println("Task5 MySQL连接成功");
        }

        @Override
        public void invoke(HotProductResult value, Context context) throws Exception {
            ps.setString(1, value.getWindowEnd());
            ps.setInt(2, value.getRankNum());
            ps.setString(3, value.getItemNameCn());
            ps.setLong(4, value.getClickCount());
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

    public static String itemIdToName(String itemId) {
        switch (itemId) {
            case "i_1":
                return "智能手机";
            case "i_2":
                return "笔记本电脑";
            case "i_3":
                return "无线耳机";
            case "i_4":
                return "智能手表";
            case "i_5":
                return "平板电脑";
            case "i_6":
                return "游戏机";
            case "i_7":
                return "数码相机";
            default:
                return "未知商品";
        }
    }

    public static String formatTime(long ts) {
        return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(ts));
    }

    public static long parseTime(String timeStr) throws Exception {
        return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(timeStr).getTime();
    }

    public static class ProductClickCount {
        private String itemId;
        private String itemNameCn;
        private long clickCount;
        private String windowEnd;

        public ProductClickCount() {
        }

        public ProductClickCount(String itemId, String itemNameCn, long clickCount, String windowEnd) {
            this.itemId = itemId;
            this.itemNameCn = itemNameCn;
            this.clickCount = clickCount;
            this.windowEnd = windowEnd;
        }

        public String getItemId() {
            return itemId;
        }

        public void setItemId(String itemId) {
            this.itemId = itemId;
        }

        public String getItemNameCn() {
            return itemNameCn;
        }

        public void setItemNameCn(String itemNameCn) {
            this.itemNameCn = itemNameCn;
        }

        public long getClickCount() {
            return clickCount;
        }

        public void setClickCount(long clickCount) {
            this.clickCount = clickCount;
        }

        public String getWindowEnd() {
            return windowEnd;
        }

        public void setWindowEnd(String windowEnd) {
            this.windowEnd = windowEnd;
        }
    }

    public static class HotProductResult {
        private String windowEnd;
        private int rankNum;
        private String itemNameCn;
        private long clickCount;

        public HotProductResult() {
        }

        public HotProductResult(String windowEnd, int rankNum, String itemNameCn, long clickCount) {
            this.windowEnd = windowEnd;
            this.rankNum = rankNum;
            this.itemNameCn = itemNameCn;
            this.clickCount = clickCount;
        }

        public String getWindowEnd() {
            return windowEnd;
        }

        public void setWindowEnd(String windowEnd) {
            this.windowEnd = windowEnd;
        }

        public int getRankNum() {
            return rankNum;
        }

        public void setRankNum(int rankNum) {
            this.rankNum = rankNum;
        }

        public String getItemNameCn() {
            return itemNameCn;
        }

        public void setItemNameCn(String itemNameCn) {
            this.itemNameCn = itemNameCn;
        }

        public long getClickCount() {
            return clickCount;
        }

        public void setClickCount(long clickCount) {
            this.clickCount = clickCount;
        }

        @Override
        public String toString() {
            return "HotProductResult{" +
                    "windowEnd='" + windowEnd + '\'' +
                    ", rankNum=" + rankNum +
                    ", itemNameCn='" + itemNameCn + '\'' +
                    ", clickCount=" + clickCount +
                    '}';
        }
    }
}