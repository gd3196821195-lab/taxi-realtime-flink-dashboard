package org.example.cunlin6;

import org.apache.commons.lang3.SystemUtils;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import java.util.concurrent.TimeUnit;

/**
 * Checkpoint 状态管理实践
 * 输入普通单词做词频统计；
 * 如果输入 bug，则故意抛异常，用于观察 Checkpoint + 重启恢复效果。
 */
public class CheckpointExample {

    public static void main(String[] args) {

        // 1. 初始化环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 2. 设置状态后端
        env.setStateBackend(new HashMapStateBackend());

        // 3. 开启 Checkpoint
        env.enableCheckpointing(1000);

        // 4. 设置 Checkpoint 存储路径
        if (SystemUtils.IS_OS_WINDOWS) {
            env.getCheckpointConfig().setCheckpointStorage("file:///D:/ckp");
        } else {
            env.getCheckpointConfig().setCheckpointStorage("hdfs://hadoop:9000/user/flink/realtime/ckp");
        }

        // 5. Checkpoint 其他配置
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(20);
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
        );
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(60000);
        env.getCheckpointConfig().enableUnalignedCheckpoints();

        // 6. 设置重启策略
        env.setRestartStrategy(
                RestartStrategies.fixedDelayRestart(3, Time.of(5, TimeUnit.SECONDS))
        );

        // 7. socket 输入
        DataStream<String> socketSource = env.socketTextStream("192.168.100.129", 9002, "\n");

        // 8. 转换：词频统计，输入 bug 时故意报错
        DataStream<Tuple2<String, Integer>> stream = socketSource
                .flatMap(new FlatMapFunction<String, Tuple2<String, Integer>>() {
                    @Override
                    public void flatMap(String line, Collector<Tuple2<String, Integer>> out) {
                        String[] words = line.split(" ");
                        for (String word : words) {
                            if ("bug".equals(word)) {
                                System.out.println("输入了 bug，程序故意抛异常...");
                                throw new RuntimeException("bug...");
                            } else {
                                out.collect(new Tuple2<>(word, 1));
                            }
                        }
                    }
                })
                .keyBy(t -> t.f0)
                .sum(1);

        // 9. 输出
        stream.print("Checkpoint词频");

        // 10. 启动
        try {
            env.execute("CheckpointExample");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}