package org.example.cunlin7;

import org.example.entity.SensorReading;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class Demo05_UpsertKafkaSinkDemo {

    public static void main(String[] args) throws Exception {

        //初始化env、TableEnv
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        //Source Table(Kafka)
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.STRING())
                .column("timestamp", DataTypes.BIGINT())
                .column("time", DataTypes.STRING())
                .column("temprature", DataTypes.DOUBLE())
                .build();

        tableEnv.createTable("sensor_t",
                TableDescriptor.forConnector("kafka")
                        .option("topic", "t1")  //连接器及format格式的相关参数
                        .option("properties.bootstrap.servers", "ubuntu:9092")
                        .option("properties.group.id", "testGroup1")
                        .option("scan.startup.mode", "latest-offset")
                        .schema(schema)
                        .format("csv")
                        .build());

//        tableEnv.executeSql("desc sensor_t").print();
//        tableEnv.executeSql( "select id,count(*) AS cnt from sensor_t group by id").print();

//        //Sink Table，Kafka追加模式，报错
//        tableEnv.executeSql(
//                "CREATE TABLE t_kafka (                                         "
//                        + "  `id` string,                                          "
//                        + "  `cnt` bigint                                          "
//                        + ") WITH (                                                "
//                        + "  'connector' = 'kafka',                                "
//                        + "  'topic' = 't3',                                       "
//                        + "  'properties.bootstrap.servers' = 'ubuntu:9092',       "
//                        + "  'format' = 'csv'                                      "
//                        + ")                                                       "
//        );
//        tableEnv.executeSql("insert into t_kafka " +
//                "select id,count(*) AS cnt from sensor_t group by id").print();

        //Sink Table，Upsert-Kafka模式，正确
        tableEnv.executeSql(
                "CREATE TABLE t_upsert_kafka (                                  "
                        + "  `id` string primary key,                              "
                        + "  `cnt` bigint                                          "
                        + ") WITH (                                                "
                        + "  'connector' = 'upsert-kafka',                         "
                        + "  'topic' = 't3',                                       "
                        + "  'properties.bootstrap.servers' = 'ubuntu:9092',       "
                        + "  'key.format' = 'csv',                                 "
                        + "  'value.format' = 'csv'                                "
                        + ")                                                       "
        );
        tableEnv.executeSql("insert into t_upsert_kafka " +
                "select id,count(*) AS cnt from sensor_t group by id").print();


    }
}
