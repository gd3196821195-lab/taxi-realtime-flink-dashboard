package org.example.cunlin4.Two;

import org.apache.flink.streaming.api.windowing.triggers.EventTimeTrigger;
import org.apache.flink.streaming.api.windowing.triggers.Trigger;
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

public class MySensorTrigger extends Trigger<SocketWindowTrigger.OrderEvent, TimeWindow> {

    private static final EventTimeTrigger DEFAULT_TRIGGER = EventTimeTrigger.create();

    @Override
    public TriggerResult onElement(SocketWindowTrigger.OrderEvent element,
                                   long timestamp,
                                   TimeWindow window,
                                   TriggerContext ctx) throws Exception {
        ctx.registerEventTimeTimer(window.maxTimestamp());

        if (element != null && element.getOrderId() == 2) {
            return TriggerResult.FIRE;
        }

        return DEFAULT_TRIGGER.onElement(element, timestamp, window, ctx);
    }

    @Override
    public TriggerResult onEventTime(long time, TimeWindow window, TriggerContext ctx) throws Exception {
        return DEFAULT_TRIGGER.onEventTime(time, window, ctx);
    }

    @Override
    public TriggerResult onProcessingTime(long time, TimeWindow window, TriggerContext ctx) throws Exception {
        return DEFAULT_TRIGGER.onProcessingTime(time, window, ctx);
    }

    @Override
    public void clear(TimeWindow window, TriggerContext ctx) throws Exception {
        DEFAULT_TRIGGER.clear(window, ctx);
    }
}