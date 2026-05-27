package org.example.cunlin7;

import org.example.entity.SensorReading;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class Demo06_JdbcSinkDemo {

    public static void main(String[] args) throws Exception {
        //初始化env、TableEnv
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        //法2：table api：创建一个Table对象
        //建表
        Table kafkaTable = tableEnv.from(TableDescriptor
                .forConnector("kafka" ) //指定连接器
                .schema(Schema.newBuilder() //指定表结构
                        .column("id", DataTypes.STRING())
                        .column("timestamp", DataTypes.BIGINT())
                        .column("time",  DataTypes.TIMESTAMP(3))  //时间戳字段
                        .column("temprature", DataTypes.DOUBLE())
                        .build())
                .format("csv" ) //指定数据源的数据格式
                .option("topic", "t1" ) //连接器及format格式的相关参数
                .option("properties.bootstrap.servers", "ubuntu:9092" )
                .option("properties.group.id", "testGroup1" )
                .option("scan.startup.mode", "latest-offset" )
                .build());

        tableEnv.createTemporaryView("sensor_source_t", kafkaTable);

        //Sink Table(Jdbc)，
        //参考：https://nightlies.apache.org/flink/flink-docs-release-1.16/docs/connectors/table/jdbc/

        //目标表1：append模式
//        tableEnv.executeSql(
//                "CREATE TABLE sensor_target_t (                                    "
//                        + "  id string,                                            "
//                        + "  `timestamp` bigint,                                   "
//                        + "  `time` timestamp,                                     "
//                        + "  temprature double                                     "
//                        + ") WITH (                                                "
//                        + "  'connector' = 'jdbc',                                 "
//                        + "  'url' = 'jdbc:mysql://ubuntu:3306/realtime',          "
//                        + "  'table-name' = 'sensor_t',                            "
//                        + "  'username' = 'root',                                  "
//                        + "  'password' = 'hadoop'                                 "
//                        + ")                                                       "
//        );
//        //执行sql（sink）
//        tableEnv.executeSql("insert into sensor_target_t " +
//                "select id, `timestamp`, `time`, temprature from sensor_source_t").print();


        //目标表2：upsert模式
        tableEnv.executeSql(
                "CREATE TABLE t_sensor_count (                                  "
                        + "  sensor_id string primary key,                         "
                        + "  cnt bigint                                            "
                        + ") WITH (                                                "
                        + "  'connector' = 'jdbc',                                 "
                        + "  'url' = 'jdbc:mysql://ubuntu:3306/realtime',          "
                        + "  'table-name' = 'sensor_count',                        "
                        + "  'username' = 'root',                                  "
                        + "  'password' = 'hadoop'                                 "
                        + ")                                                       "
        );

        //执行sql（sink）
        tableEnv.executeSql("insert into t_sensor_count " +
                "select id,count(*) AS cnt from sensor_source_t group by id").print();

        env.execute();

    }

}
