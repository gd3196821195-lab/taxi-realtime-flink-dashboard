package org.example.cunlin5;

import org.example.entity.SensorReading;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.Date;

public class SocketWindowSideOutput {

    public static void main(String[] args) throws Exception {
        //1.初始化env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        //2.source
        DataStreamSource<String> source = env.socketTextStream("192.168.100.129", 9001, "\n");
        //3.transform
        SingleOutputStreamOperator<SensorReading> stream1 = source.map(new MapFunction<String, SensorReading>() {
            @Override
            public SensorReading map(String line) throws Exception {
                return new SensorReading(line);
            }
        });
        //设置Watermark策略，指定允许乱序的最大延迟时间为3s，并指定EventTime对应字段
        WatermarkStrategy<SensorReading> watermarkStrategy = WatermarkStrategy.<SensorReading>forBoundedOutOfOrderness(Duration.ofSeconds(3))
                .withTimestampAssigner(new SerializableTimestampAssigner<SensorReading>() {
                    @Override
                    public long extractTimestamp(SensorReading sr, long recordTimestamp) {
                        //重点：指定EventTime对应的字段
                        return sr.getTs();
                    }
                });
        SingleOutputStreamOperator<SensorReading> stream2 = stream1.assignTimestampsAndWatermarks(watermarkStrategy);
        //定义侧输出流标签
        OutputTag<SensorReading> outputTag = new OutputTag<SensorReading>("late"){};
        SingleOutputStreamOperator<String> stream3 = stream2
                .windowAll(TumblingEventTimeWindows.of(Time.seconds(5))) //注意，这里未进行keyBy，而是全局开窗
                .allowedLateness(Time.minutes(1))   //注意：允许延迟1min再关闭窗口，这1min迟到的数据会更新窗口计算结果
                .sideOutputLateData(outputTag)  //注意：最终迟到数据都统一搜集到侧输出流中
                .process(new ProcessAllWindowFunction<SensorReading, String, TimeWindow>() {
                    @Override
                    public void process(Context context, Iterable<SensorReading> elements, Collector<String> out){
                        TimeWindow window = context.window();
                        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
                        String startTime = sdf.format(new Date(Long.valueOf(window.getStart())));
                        String endTime = sdf.format(new Date(Long.valueOf(window.getEnd())));
                        long count = 0;
                        for (SensorReading sr : elements) {
                            count++;
                        }
                        out.collect("window: [" + startTime + " , " + endTime + ")"+",count: " + count);
                    }
                });

        //4.sink
        //打印正常计算结果
        stream3.print();
        //获取并打印侧输出流
        DataStream<SensorReading> sideOutputStream = stream3.getSideOutput(outputTag);
        sideOutputStream.print("late_data");

        //5.启动env
        env.execute("SocketWindowSideOutput");
    }

}
