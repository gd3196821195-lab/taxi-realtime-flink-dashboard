/**
 * SocketWindowProcessingTime - Flink处理时间窗口演示
 * 
 * 主要功能：
 * 1. 从Socket接收传感器数据
 * 2. 基于处理时间（Processing Time）处理数据
 * 3. 使用5秒滚动窗口进行聚合
 * 4. 计算每个窗口的传感器数据数量
 * 
 * 核心特性：处理时间
 * - 基于Flink处理数据的时间，而非数据本身携带的时间戳
 * - 与数据中的时间字段无关，只关注数据进入Flink的顺序
 * - 窗口触发时机由Flink的内部时钟决定
 * - 简单但可能受系统负载影响
 * 
 * 学习要点：
 * 1. 处理时间（Processing Time）概念
 * 2. 处理时间窗口的使用
 * 3. 与事件时间窗口的区别
 * 4. 处理时间的优缺点
 */
package org.example.cunlin5;

import org.example.entity.SensorReading;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.text.SimpleDateFormat;
import java.util.Date;

public class SocketWindowProcessingTime {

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
        // 注意：即使SensorReading包含时间戳字段，处理时间窗口也不会使用它
        SingleOutputStreamOperator<SensorReading> stream1 = source.map(new MapFunction<String, SensorReading>() {
            @Override
            public SensorReading map(String line) throws Exception {
                // SensorReading构造函数会解析输入字符串并创建对象
                // 虽然会解析时间戳字段，但处理时间窗口不会使用该时间戳
                return new SensorReading(line);
            }
        });
        
        // 3.2 处理时间窗口操作
        // 核心技术点：
        // - TumblingProcessingTimeWindows：处理时间滚动窗口
        // - of(Time.seconds(5))：5秒窗口大小
        // - 处理时间特性：窗口边界由Flink的内部时钟决定
        // - 与数据时间戳无关：无论数据中的时间字段是什么值，都按处理时间分配窗口
        SingleOutputStreamOperator<String> stream2 = stream1
                .windowAll(TumblingProcessingTimeWindows.of(Time.seconds(5))) // 5秒处理时间滚动窗口
                .process(new ProcessAllWindowFunction<SensorReading, String, TimeWindow>() {
                    @Override
                    public void process(Context context, Iterable<SensorReading> elements, Collector<String> out){
                        /**
                         * 全量聚合：统计当前窗口中的元素个数
                         * 注意：这里的窗口时间范围是基于处理时间的
                         * 与数据本身的时间戳无关
                         */
                        TimeWindow window = context.window();

                        // 格式化窗口时间范围为可读格式
                        // 这些时间戳是处理时间，不是数据中的时间戳
                        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
                        String startTime = sdf.format(new Date(window.getStart())); // 窗口开始时间（处理时间）
                        String endTime = sdf.format(new Date(window.getEnd()));     // 窗口结束时间（处理时间）

                        // 统计窗口内的元素数量
                        long count = 0;
                        for (SensorReading sr : elements) {
                            // 即使sr包含时间戳字段，也不会影响窗口分配
                            count++;
                        }
                        
                        // 输出结果，包含窗口时间范围和元素数量
                        out.collect("window: [" + startTime + " , " + endTime + ")"+",count: " + count);
                    }
                });

        // ========== 4. 数据输出（Sink） ==========
        // 打印处理结果到控制台
        stream2.print();

        // ========== 5. 启动执行环境 ==========
        // 启动Flink作业执行，作业名称为"SocketWindowProcessingTime"
        env.execute("SocketWindowProcessingTime");
    }

}
