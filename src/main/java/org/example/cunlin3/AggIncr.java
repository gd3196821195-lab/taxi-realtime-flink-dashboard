package org.example.cunlin3;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

public class AggIncr {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStreamSource<String> source = env.socketTextStream("192.168.100.129", 9001);
        SingleOutputStreamOperator<Integer> map = source.map(x -> Integer.parseInt(x));
        SingleOutputStreamOperator<Integer> reduce = map.windowAll(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .reduce((x, y) -> {
                    System.out.println("执行reduce操作：" + x + "," + y + ",此次结果为" +( x + y));
                    return x + y;
                });
        reduce.print();
        env.execute();
    }
}
