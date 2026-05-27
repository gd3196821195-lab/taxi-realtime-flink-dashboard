package org.example.cunlin;

import org.example.entity.WordCount;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class KafkaSinkDemo {

    public static void main(String[] args) throws Exception {

        //1.初始化env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
//        env.setStreamTimeCharacteristic(TimeCharacteristic.ProcessingTime);
        //2.source
        DataStream<String> socketStream = env.socketTextStream("192.168.100.129", 9001, "\n");

        //3.transform
        DataStream<String> stream1 = socketStream.flatMap(new FlatMapFunction<String, String>() {
            @Override
            public void flatMap(String line, Collector<String> out) throws Exception {
                String[] words = line.split(" ");
                for (String word : words) {
                    out.collect(word);
                }
            }
        });
        SingleOutputStreamOperator<WordCount> stream2 = stream1.map(new MapFunction<String, WordCount>() {
            @Override
            public WordCount map(String word) throws Exception {
                return new WordCount(word, 1);
            }
        });

        SingleOutputStreamOperator<WordCount> stream3 = stream2.keyBy("word")
//                .timeWindow(Time.seconds(5), Time.seconds(1))
                .sum("count");
        SingleOutputStreamOperator<String> stream4 = stream3.map(w -> w.toString());

        //4.sink
        //结果输出（sink）到Kafka的Topic中
        stream4.print();
        KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
                .setBootstrapServers("192.168.100.129:9092")  //bootstrap servers
                .setRecordSerializer(KafkaRecordSerializationSchema
                        .<String>builder()
                        .setTopic("t2")  //topic
                        .setValueSerializationSchema(new SimpleStringSchema())  //序列化器
                        .build()
                )
                .setDeliverGuarantee(DeliveryGuarantee.AT_LEAST_ONCE) //一致性语义，目前采用DeliveryGuarantee.EXACTLY_ONCE会报错，推测是未开启CKP
//                .setTransactionalIdPrefix("deitedu-") //事务前缀
//                .setKafkaProducerConfig()   //可以设置Producer相应的那些Properties
                .build();

        stream4.sinkTo(kafkaSink);


        //5.启动env
        env.execute("KafkaSinkDemo");
    }

}
















