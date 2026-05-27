package org.example.cunlin4.Two;

import org.apache.flink.streaming.api.windowing.triggers.Trigger;
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

public class MySensorTriggerDim extends Trigger<SocketWindowTriggerDimJob.OrderEvent, TimeWindow> {

    @Override
    public TriggerResult onElement(SocketWindowTriggerDimJob.OrderEvent element,
                                   long timestamp,
                                   TimeWindow window,
                                   TriggerContext ctx) throws Exception {

        // 处理时间窗口：注册窗口结束时间
        ctx.registerProcessingTimeTimer(window.getEnd());

        // orderId == 2 时立即触发一次，但不清空窗口
        if (element != null && element.getOrderId() == 2) {
            return TriggerResult.FIRE;
        }

        return TriggerResult.CONTINUE;
    }

    @Override
    public TriggerResult onProcessingTime(long time,
                                          TimeWindow window,
                                          TriggerContext ctx) {
        if (time >= window.getEnd()) {
            return TriggerResult.FIRE;
        }
        return TriggerResult.CONTINUE;
    }

    @Override
    public TriggerResult onEventTime(long time,
                                     TimeWindow window,
                                     TriggerContext ctx) {
        return TriggerResult.CONTINUE;
    }

    @Override
    public void clear(TimeWindow window, TriggerContext ctx) throws Exception {
        ctx.deleteProcessingTimeTimer(window.getEnd());
    }
}