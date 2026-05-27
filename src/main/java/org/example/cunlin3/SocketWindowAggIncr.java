package org.example.cunlin3;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

public class SocketWindowAggIncr {
    public static void main(String[] args) throws Exception {

        //env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        //source
        DataStreamSource<String> source = env.socketTextStream("192.168.100.129", 9001, "\n");
        //transform
        SingleOutputStreamOperator<Integer> stream = source.map(s -> Integer.parseInt(s))
                //滚动窗口，窗口大小=10s，由于当前不是一个keyedStream，所以不能使用window方法
                .windowAll(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                //.sum(0)  //sum和下面的reduce等价
                .reduce(new ReduceFunction<Integer>() {
                    @Override
                    public Integer reduce(Integer i1, Integer i2) throws Exception {
                        int s = i1 + i2;
                        System.out.println("执行reduce操作：[" + i1 + "," + i2 + "]，此次reduce结果为：" + s + "\n");
                        return s;
                    }
                });

        //sink
        stream.print();

        //启动env
        env.execute("SocketWindowAggIncr");

    }

}
