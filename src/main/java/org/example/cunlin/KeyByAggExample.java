package org.example.cunlin;

import org.example.entity.SensorReading;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class KeyByAggExample {

    public static void main(String[] args) throws Exception {

        // 1. 初始化 env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 2. source
        DataStreamSource<String> socketSource = env.socketTextStream("192.168.100.129", 9001, "\n");

        // 3. transform
        SingleOutputStreamOperator<SensorReading> stream1 = socketSource.map(new MapFunction<String, SensorReading>() {
            @Override
            public SensorReading map(String line) throws Exception {
                return new SensorReading(line);
            }
        });

        SingleOutputStreamOperator<SensorReading> stream2 = stream1
                .keyBy("id")
                .min("vc");

        // 4. sink
        stream2.print();

        // 5. 运行 env
        env.execute("KeyByAggExample");
    }
}