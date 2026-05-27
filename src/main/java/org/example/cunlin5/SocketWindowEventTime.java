/**
 * SocketWindowEventTime - Flink事件时间窗口演示
 * 
 * 主要功能：
 * 1. 从Socket接收传感器数据
 * 2. 基于事件时间（Event Time）处理数据
 * 3. 使用5秒滚动窗口进行聚合
 * 4. 计算每个窗口的传感器数据数量
 * 
 * 核心特性：事件时间
 * - 基于数据本身携带的时间戳，而非Flink处理数据的时间
 * - 与数据进入Flink的顺序无关，只关注数据本身的时间
 * - 窗口触发时机由水位线推进决定
 * - 本示例使用单调递增时间戳策略
 * 
 * 学习要点：
 * 1. 事件时间（Event Time）概念
 * 2. 水位线（Watermark）机制
 * 3. 事件时间窗口的使用
 * 4. 与处理时间窗口的区别
 * 5. 乱序数据处理
 */
package org.example.cunlin5;

import org.example.entity.SensorReading;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.Date;

public class SocketWindowEventTime {

    public static void main(String[] args) throws Exception {

        // ========== 1. 初始化执行环境 ==========
        // 创建Flink流处理执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 设置并行度为1，便于观察输出顺序
        env.setParallelism(1);

        // ========== 2. 数据源配置 ==========
        // 从Socket接收文本数据流作为数据源
        // 参数说明：主机地址、端口号、分隔符
        DataStreamSource<String> source = env.socketTextStream("192.168.100.129", 9001, "\n");

        // ========== 3. 数据转换处理 ==========
        
        // 3.1 数据格式转换：将字符串转换为SensorReading对象
        SingleOutputStreamOperator<SensorReading> stream1 = source.map(new MapFunction<String, SensorReading>() {
            @Override
            public SensorReading map(String line) throws Exception {
                // SensorReading构造函数会解析输入字符串并创建对象
                return new SensorReading(line);
            }
        });
        
        // 3.2 水位线策略配置
        // 核心技术点：
        // - forMonotonousTimestamps：适用于时间戳单调递增的场景
        // - withTimestampAssigner：指定事件时间字段（从SensorReading中提取）
        WatermarkStrategy<SensorReading> watermarkStrategy = WatermarkStrategy.<SensorReading>forMonotonousTimestamps()
                .withTimestampAssigner(new SerializableTimestampAssigner<SensorReading>() {
                    @Override
                    public long extractTimestamp(SensorReading sr, long recordTimestamp) {
                        // 重点：指定事件时间字段，返回毫秒级时间戳
                        // 这个时间戳将用于水位线计算和窗口分配
                        return sr.getTs();
                    }
                });
        
        // 3.3 分配时间戳和水位线
        // 此步骤将水位线策略应用到数据流
        // 后续的窗口操作将基于事件时间进行
        SingleOutputStreamOperator<SensorReading> stream2 = stream1.assignTimestampsAndWatermarks(watermarkStrategy);
        
        // 3.4 事件时间窗口操作
        // 核心技术点：
        // - TumblingEventTimeWindows：事件时间滚动窗口
        // - of(Time.seconds(5))：5秒窗口大小
        // - 事件时间特性：窗口边界由数据的时间戳决定
        // - 与处理时间无关：只关注数据本身的时间戳
        SingleOutputStreamOperator<String> stream3 = stream2
                .windowAll(TumblingEventTimeWindows.of(Time.seconds(5))) // 5秒事件时间滚动窗口
                .process(new ProcessAllWindowFunction<SensorReading, String, TimeWindow>() {
                    @Override
                    public void process(Context context, Iterable<SensorReading> elements, Collector<String> out){
                        /**
                         * 全量聚合：统计当前窗口中的元素个数
                         * 注意：这里的窗口时间范围是基于事件时间的
                         * 由数据本身的时间戳决定
                         */
                        TimeWindow window = context.window();

                        // 格式化窗口时间范围为可读格式
                        // 这些时间戳是事件时间，基于数据中的时间戳
                        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
                        String startTime = sdf.format(new Date(window.getStart())); // 窗口开始时间（事件时间）
                        String endTime = sdf.format(new Date(window.getEnd()));     // 窗口结束时间（事件时间）

                        // 统计窗口内的元素数量
                        long count = 0;
                        for (SensorReading sr : elements) {
                            count++;
                        }
                        
                        // 输出结果，包含窗口时间范围和元素数量
                        out.collect("window: [" + startTime + " , " + endTime + ")"+",count: " + count);
                    }
                });

        // ========== 4. 数据输出（Sink） ==========
        // 打印处理结果到控制台
        stream3.print();

        // ========== 5. 启动执行环境 ==========
        // 启动Flink作业执行，作业名称为"SocketWindowEventTime"
        env.execute("SocketWindowEventTime");
    }

}