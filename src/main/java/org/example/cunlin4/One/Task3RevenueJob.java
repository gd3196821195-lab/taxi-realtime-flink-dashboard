package org.example.cunlin4.One;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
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
import java.util.Properties;

public class Task3RevenueJob {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "192.168.100.129:9092");
        props.setProperty("group.id", "task3-revenue-group-v2");
        props.setProperty("auto.offset.reset", "latest");

        DataStream<String> stream = env.addSource(
                new FlinkKafkaConsumer<>("test1", new SimpleStringSchema(), props)
        );

        DataStream<Double> purchaseAmountStream = stream
                .map(line -> {
                    JSONObject obj = JSON.parseObject(line);
                    String action = obj.getString("action");
                    Double amount = obj.getDouble("amount");

                    if ("purchase".equals(action) && amount != null && amount > 0) {
                        return amount;
                    } else {
                        return 0.0;
                    }
                })
                .returns(Types.DOUBLE)
                .filter(amount -> amount > 0);

        DataStream<Double> totalRevenueStream = purchaseAmountStream
                .keyBy(x -> "total")
                .process(new RevenueSumProcess());

        totalRevenueStream.print("任务3销售额结果");
        totalRevenueStream.addSink(new RevenueMySQLSink());

        env.execute("Task3RevenueJob");
    }

    public static class RevenueSumProcess extends KeyedProcessFunction<String, Double, Double> {

        private ValueState<Double> totalState;

        @Override
        public void open(Configuration parameters) {
            totalState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("total-revenue-state", Double.class)
            );
        }

        @Override
        public void processElement(Double value, Context ctx, Collector<Double> out) throws Exception {
            Double currentTotal = totalState.value();
            if (currentTotal == null) {
                currentTotal = 0.0;
            }

            currentTotal += value;
            totalState.update(currentTotal);

            out.collect(currentTotal);
        }
    }

    public static class RevenueMySQLSink extends RichSinkFunction<Double> {

        private Connection conn;
        private PreparedStatement ps;

        @Override
        public void open(Configuration parameters) throws Exception {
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
                        "REPLACE INTO total_revenue(id, total_amount) VALUES (1, ?)"
                );

                System.out.println("Task3 MySQL连接成功");
            } catch (Exception e) {
                System.out.println("Task3 MySQL连接失败");
                e.printStackTrace();
                throw e;
            }
        }

        @Override
        public void invoke(Double value, Context context) throws Exception {
            ps.setDouble(1, value);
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