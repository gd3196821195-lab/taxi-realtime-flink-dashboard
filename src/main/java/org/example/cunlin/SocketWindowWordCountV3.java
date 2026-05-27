package org.example.cunlin;


import org.example.entity.WordCount;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;


public class SocketWindowWordCountV3 {

    public static void main(String[] args) throws Exception {

        //1.初始化env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        //2.source
        DataStreamSource<String> socketSource = env.socketTextStream("192.168.100.129", 9001, "\n");
        //3.transformation

        SingleOutputStreamOperator<String> flatMap = socketSource.flatMap(new FlatMapFunction<String, String>() {
            @Override
            public void flatMap(String line, Collector<String> out) throws Exception {
                String[] words = line.split(" ");
                for (String word : words) {
                    out.collect(word);
                }
            }
        });
        SingleOutputStreamOperator<WordCount> stream2 = flatMap.map(new MapFunction<String, WordCount>() {
            @Override
            public WordCount map(String value) throws Exception {
                return new WordCount(value, 1);
            }
        });

        SingleOutputStreamOperator<WordCount> stream3 = stream2.keyBy("word")
                .reduce(new ReduceFunction<WordCount>() {
                    @Override
                    public WordCount reduce(WordCount w1, WordCount w2) throws Exception {
                        return new WordCount(w1.getWord(), w1.getCount() + w2.getCount());
                    }
                });
        //4.sink
        stream3.print().setParallelism(1);
        //5.运行env
        env.execute("SocketWindowWordCountV2");
    }

}
