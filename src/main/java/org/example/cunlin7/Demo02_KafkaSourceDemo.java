package org.example.cunlin7;

import org.example.entity.SensorReading;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class Demo02_KafkaSourceDemo {

    public static void main(String[] args) throws Exception {
        //初始化env、TableEnv
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        //Source Table(Kafka)
        // 法1: sql
//        tableEnv.executeSql(
//                "CREATE TABLE t_kafka (                                         "
//                        + "  id string,                                            "
//                        + "  `timestamp` bigint,                                   "
//                        + "  `time` timestamp(3),                                  "
//                        + "  temprature double                                     "
//                        + ") WITH (                                                "
//                        + "  'connector' = 'kafka',                                "
//                        + "  'topic' = 't1',                                       "
//                        + "  'properties.bootstrap.servers' = 'ubuntu:9092',   "
//                        + "  'properties.group.id' = 'testGroup',                  "
//                        + "  'scan.startup.mode' = 'latest-offset',                "
//                        + "  'format' = 'csv',                                     "
//                        + "  'csv.field-delimiter' = ','                           "
//                        + ")                                                       "
//        );
//
//        tableEnv.executeSql("desc t_kafka").print();
//        tableEnv.executeSql("select *, CURRENT_WATERMARK(rt) AS wm from t_kafka").print();

        //法2：table api：
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.STRING())
                .column("timestamp", DataTypes.BIGINT())
                .column("time", DataTypes.STRING())
                .column("temprature", DataTypes.DOUBLE())
                .build();
        tableEnv.createTable("t_kafka",
                TableDescriptor
                        .forConnector("kafka")
                        .schema(schema)
                        .format("csv")
                        .option("topic", "t1")
                        .option("properties.bootstrap.servers", "ubuntu:9092")
                        .option("properties.group.id", "testGroup")
                        .option("scan.startup.mode", "latest-offset")
                        .option("csv.field-delimiter", ",")
                        .build());

        tableEnv.executeSql("desc t_kafka").print();
        tableEnv.executeSql("select * from t_kafka").print();
//        tableEnv.executeSql( "select id,max(temprature) AS maxTemp from t_kafka group by id").print();  //统计每个传感器的最大温度

//        env.execute();
    }

}
