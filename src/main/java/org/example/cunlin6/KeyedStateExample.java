package org.example.cunlin6;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class KeyedStateExample {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        System.out.println("开始连接 socket：192.168.100.129:9001");

        SingleOutputStreamOperator<SensorReading> stream1 = env
                .socketTextStream("192.168.100.129", 9002, "\n")
                .map(new MapFunction<String, SensorReading>() {
                    @Override
                    public SensorReading map(String line) {
                        System.out.println("收到原始数据：" + line);
                        SensorReading sr = new SensorReading(line);
                        System.out.println("解析成功：" + sr);
                        return sr;
                    }
                });

        SingleOutputStreamOperator<String> stream2 = stream1
                .keyBy(SensorReading::getSensorId)
                .flatMap(new MonitorAlertFunction());

        stream2.print("温度报警");

        env.execute("KeyedStateExample");
    }
}