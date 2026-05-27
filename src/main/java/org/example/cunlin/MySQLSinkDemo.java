package org.example.cunlin;

import org.example.entity.WordCount;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.util.Collector;

import java.sql.PreparedStatement;
import java.sql.SQLException;

public class MySQLSinkDemo {

    public static void main(String[] args) throws Exception {

        // 1. 初始化 env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 2. source
        DataStream<String> socketStream = env.socketTextStream("192.168.100.129", 9001, "\n");

        // 3. transform
        DataStream<String> stream1 = socketStream.flatMap(new FlatMapFunction<String, String>() {
            @Override
            public void flatMap(String line, Collector<String> out) {
                String[] words = line.split(" ");
                for (String word : words) {
                    if (word != null && !word.trim().isEmpty()) {
                        out.collect(word.trim());
                    }
                }
            }
        });

        SingleOutputStreamOperator<WordCount> stream2 = stream1.map(new MapFunction<String, WordCount>() {
            @Override
            public WordCount map(String word) {
                return new WordCount(word, 1);
            }
        });

        SingleOutputStreamOperator<WordCount> stream3 = stream2
                .keyBy((KeySelector<WordCount, String>) WordCount::getWord)
                .sum("count");

        // 4. sink
        stream3.print();

        String dbUrl = "jdbc:mysql://192.168.100.129:3306/realtime?useSSL=false&serverTimezone=Asia/Shanghai&characterEncoding=utf8";
        String username = "root";
        String password = "123456";
        String driverName = "com.mysql.cj.jdbc.Driver";

        String sql = "insert into wordcount(`word`,`count`) values(?,?)";

        SinkFunction<WordCount> jdbcSink = JdbcSink.sink(
                sql,
                new JdbcStatementBuilder<WordCount>() {
                    @Override
                    public void accept(PreparedStatement pstmt, WordCount w) throws SQLException {
                        pstmt.setString(1, w.getWord());
                        pstmt.setInt(2, w.getCount());
                    }
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1)
                        .withBatchIntervalMs(200)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(dbUrl)
                        .withDriverName(driverName)
                        .withUsername(username)
                        .withPassword(password)
                        .build()
        );

        stream3.addSink(jdbcSink);

        // 5. 启动 env
        env.execute("MySQLSinkDemo");
    }
}