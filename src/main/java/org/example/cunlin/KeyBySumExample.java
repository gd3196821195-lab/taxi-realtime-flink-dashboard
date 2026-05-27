package org.example.cunlin;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class KeyBySumExample {

    public static void main(String[] args) throws Exception {

        //1.初始化env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        //2.source
        DataStreamSource<String> socketSource = env.readTextFile("data/test.txt");
//        DataStreamSource<String> socketSource = env.socketTextStream("localhost", 9001, "\n");
        //3.transformation
        SingleOutputStreamOperator<String> stream1 = socketSource.flatMap(new FlatMapFunction<String, String>() {
            @Override
            public void flatMap(String line, Collector<String> out) throws Exception {
                String[] words = line.split(" ");
                for (String word : words) {
                    out.collect(word);
                }
            }
        });
        //map: String -> Tuple2
        SingleOutputStreamOperator<Tuple2<String, Integer>> stream2 = stream1.map(new MapFunction<String, Tuple2<String, Integer>>() {
            @Override
            public Tuple2<String, Integer> map(String word) throws Exception {
                return new Tuple2<String, Integer>(word, 1);
            }
        });
       //
        KeyedStream<Tuple2<String, Integer>, Tuple> tuple2TupleKeyedStream = stream2.keyBy(0);

        SingleOutputStreamOperator<Tuple2<String, Integer>> stream3 = stream2.keyBy(0)
//                .window(SlidingProcessingTimeWindows.of(Time.seconds(5), Time.seconds(1)))
                .sum(1);
//                .reduce(new ReduceFunction<Tuple2<String, Integer>>() {
//                    @Override
//                    public Tuple2<String, Integer> reduce(Tuple2<String, Integer> t1, Tuple2<String, Integer> t2) throws Exception {
//                        return new Tuple2<>(t1.f0, t1.f1 + t2.f1);
//                    }
//                });


        //4.sink
        stream3.print();
        //5.运行env
        env.execute("KeyBySumExample");
    }

}
