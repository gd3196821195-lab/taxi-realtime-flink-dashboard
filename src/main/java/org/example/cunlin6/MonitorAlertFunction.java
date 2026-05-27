package org.example.cunlin6;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

public class MonitorAlertFunction extends RichFlatMapFunction<SensorReading, String> {

    private transient ValueState<Double> temperatureState;
    private static final double THRESHOLD = 15.0;

    @Override
    public void open(Configuration parameters) throws Exception {
        temperatureState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("lastTemperature", Double.class)
        );
        System.out.println("MonitorAlertFunction 状态初始化完成");
    }

    @Override
    public void flatMap(SensorReading sr, Collector<String> out) throws Exception {
        Double lastTemp = temperatureState.value();
        Double currentTemp = sr.getTemperature();

        System.out.println("当前传感器=" + sr.getSensorId()
                + "，上次温度=" + lastTemp
                + "，本次温度=" + currentTemp);

        if (lastTemp != null) {
            double diff = Math.abs(currentTemp - lastTemp);
            System.out.println("温差=" + diff);

            if (diff > THRESHOLD) {
                String message = "报警：传感器 " + sr.getSensorId()
                        + " 上次温度=" + lastTemp
                        + "，本次温度=" + currentTemp
                        + "，温差=" + diff
                        + "，超过阈值 " + THRESHOLD + " 度！";
                out.collect(message);
            }
        }

        temperatureState.update(currentTemp);
    }
}