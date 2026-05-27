package org.example.cunlin7;

import org.example.entity.SensorReading;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

public class Demo03_ValueSourceDemo {

    public static void main(String[] args) throws Exception {

        //初始化env、TableEnv
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        //Source Table(测试数据)
        Table sensorTable = tableEnv.fromValues(
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.STRING()),
                        DataTypes.FIELD("timestamp", DataTypes.BIGINT()),
                        DataTypes.FIELD("time", DataTypes.TIMESTAMP(3)),
                        DataTypes.FIELD("temprature", DataTypes.DOUBLE())
                ),
                Row.of("sensor_1", 1617865480000L, "2021-04-08 15:04:40", 15.4),
                Row.of("sensor_2", 1617865481000L, "2021-04-08 15:04:41", 26.7),
                Row.of("sensor_3", 1617865482000L, "2021-04-08 15:04:42", 38.1),
                Row.of("sensor_2", 1617865483000L, "2021-04-08 15:04:43", 56.3)
        );

        sensorTable.printSchema();
        sensorTable.execute().print();

//        env.execute();

    }

}
