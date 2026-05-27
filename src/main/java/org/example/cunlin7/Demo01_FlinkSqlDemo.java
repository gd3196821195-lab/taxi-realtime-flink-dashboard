package org.example.cunlin7;

import org.example.entity.SensorReading;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

/**
 * FlinkSQL第一个入门程序，还是沿用DataStream API来做，只不过中间Transform部分的逻辑使用sql来实现。
 * 以此达到三个目的：
 * （1）体会到使用FlinkSQL的便捷；
 * （2）熟悉DataStream <-> Table <-> View三者之间的转换方式；
 * （3）理解ChangeLogStream的原理及使用方式。
 */
public class Demo01_FlinkSqlDemo {

    public static void main(String[] args) throws Exception {
        //1.初始化env、tableEnv
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        //2.source
        DataStreamSource<String> source = env.socketTextStream("ubuntu", 9001, "\n");

        //3.transform9
        //3.1 DataStream[String] -> DataStream[SensorReading]
        SingleOutputStreamOperator<SensorReading> sensorStream = source.map(new MapFunction<String, SensorReading>() {
            @Override
            public SensorReading map(String line) throws Exception {
                return new SensorReading(line);
            }
        });
        //3.2 DataStream -> Table -> Temprory View
        Table sensorTable = tableEnv.fromDataStream(sensorStream);
        sensorTable.printSchema();
        tableEnv.createTemporaryView("sensor_t", sensorTable);
        //3.3 Flink SQL实现业务逻辑
        ///需求1：直接打印输入数据
        String sql = "select * from sensor_t";
        Table resultTable = tableEnv.sqlQuery(sql);
        //需求2：只保留sensor_1的数据记录
//        String sql = "select * from sensor_t where id = 'sensor_1'";
//        Table resultTable = tableEnv.sqlQuery(sql);
        //需求3：统计输入元素个数
//        String sql = "select count(*) from sensor_t";
//        Table resultTable = tableEnv.sqlQuery(sql);
        //需求4：按id分组，统计各传感器的总记录数、最大温度值、最小温度值、平均温度值
//        String sql = "select id,count(*) AS cnt, max(temprature) AS maxTemp, min(temprature) AS minTemp, avg(temprature) AS avgTemp from sensor_t group by id";
//        Table resultTable = tableEnv.sqlQuery(sql);

        //3.4 Table -> DataStream
//        DataStream<Row> stream = tableEnv.toDataStream(resultTable);
        DataStream<Row> stream = tableEnv.toChangelogStream(resultTable);

        //4.sink
        stream.print();

        //5.启动env
        env.execute();

    }

}
