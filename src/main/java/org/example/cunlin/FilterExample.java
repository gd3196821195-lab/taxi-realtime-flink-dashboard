package org.example.cunlin;

import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class FilterExample {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStreamSource<String> sourceStream = env.readTextFile("data/sensor.txt");
        SingleOutputStreamOperator<String> stream1 = sourceStream.filter(new FilterFunction<String>() {
            @Override
            public boolean filter(String line) throws Exception {
                return Double.valueOf(line.split(",")[3]) <= 35.0;
            }
        });
        //4.sink
        stream1.print();
        env.execute("FilterExample");
    }

}
