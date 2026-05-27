package org.example.cunlin3;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class SocketWindowAggFull {
    public static void main(String[] args) throws Exception {

        //env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        //source
        DataStreamSource<String> socketSource = env.socketTextStream("192.168.100.129", 9001, "\n");

        //transform
        // 转换操作：将每行数据拆分为单词并转换为(word, 1)元组
        DataStream<Tuple2<String, Integer>> stream1 = socketSource.flatMap((String line, Collector<Tuple2<String, Integer>> out) -> {
            String[] words = line.split(" ");
            for (String word : words) {
                out.collect(new Tuple2<>(word, 1));
            }
        }).returns(Types.TUPLE(Types.STRING, Types.INT)); // 显式指定返回类型

        //使用process function实现全量窗口聚合功能
        SingleOutputStreamOperator<Tuple2<String, Integer>> stream2 = stream1.keyBy(t -> t.f0)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .process(new ProcessWindowFunction<Tuple2<String, Integer>, Tuple2<String, Integer>, String, TimeWindow>() {
                    @Override
                    public void process(String key, Context context, Iterable<Tuple2<String, Integer>> inputs, Collector<Tuple2<String, Integer>> out) throws Exception {
                        System.out.println("process方法执行，当前key是"+key+"，对应的分组数据集合为："+inputs);
                        String word = "";
                        int counter = 0;
                        //遍历输入数据集合
                        for (Tuple2<String, Integer> t : inputs) {
                            word = t.f0;
                            counter += t.f1;
                        }
                        out.collect(new Tuple2<>(word, counter));
                        System.out.println("process window: " + context.window());
                        System.out.println("----------------------------------------------------------------");
                    }
                });

        //sink
        stream2.print();

        //启动env
        env.execute("SocketWindowAggFull");
    }
}
