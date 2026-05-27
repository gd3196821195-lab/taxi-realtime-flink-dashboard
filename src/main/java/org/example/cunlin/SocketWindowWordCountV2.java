package org.example.cunlin;


import org.example.entity.WordCount;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;


public class SocketWindowWordCountV2 {

    public static void main(String[] args) throws Exception {

        //1.初始化env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        //2.source
        DataStreamSource<String> socketSource = env.socketTextStream("192.168.100.129", 9001, "\n");
        //3.transformation

        SingleOutputStreamOperator<WordCount> stream2 = socketSource.flatMap(new FlatMapFunction<String, WordCount>() {
            @Override
            public void flatMap(String line, Collector<WordCount> out) throws Exception {
                String[] words = line.split(" ");
                for (String word : words) {
                    new WordCount(word,1);
                    WordCount wordCount = new WordCount(word, 1);
                    out.collect(wordCount);
                }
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
