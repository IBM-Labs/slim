package exp2.candidate;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.TimestampData;
import java.util.HashMap;
import java.util.Map;

public final class PlumbingCheck {
    public static void main(String[] a) throws Exception {
        long t1 = 1420070400000L, t2 = t1 + 7000;
        GenericRowData pu = GenericRowData.of(1L, 161L, 1L, TimestampData.fromEpochMillis(t2));
        GenericRowData d = GenericRowData.of(1L, 236L, 170L, 900L, 1080L, TimestampData.fromEpochMillis(t1));
        GenericRowData ep = GenericRowData.of(Plumbing.PICKUP, pu, null), ed = GenericRowData.of(Plumbing.DROPOFF, null, d);
        if (Plumbing.eventTime(ep) != t2 || Plumbing.eventTime(ed) != t1) throw new AssertionError("eventTime");
        Plumbing.SqlWatermark g = new Plumbing.SqlWatermark();
        long[] last = {Long.MIN_VALUE};
        WatermarkOutput out = new WatermarkOutput() {
            public void emitWatermark(Watermark w) { last[0] = w.getTimestamp(); }
            public void markIdle() {}
            public void markActive() {}
        };
        g.onPeriodicEmit(out);
        if (last[0] != Long.MIN_VALUE) throw new AssertionError("watermark before any event");
        g.onEvent(ep, Plumbing.eventTime(ep), out); g.onEvent(ed, Plumbing.eventTime(ed), out); g.onPeriodicEmit(out);
        if (last[0] != t2 - 4000) throw new AssertionError("watermark " + last[0]);
        Map<String, String> args = new HashMap<>(); args.put("input-topic", "x"); args.put("stop-offsets", "0:10,1:20");
        java.lang.reflect.Method m = Plumbing.class.getDeclaredMethod("stopAt", Map.class); m.setAccessible(true);
        Object init = m.invoke(null, args);
        System.out.println("PLUMBING-CHECK OK: eventTime, watermark = max - 4 s (" + last[0] + "), stop-offsets -> " + init.getClass().getSimpleName());
    }
}
