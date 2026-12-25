package exp2.candidate;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.formats.json.JsonParserRowDataDeserializationSchema;
import org.apache.flink.table.data.RowData;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

public final class PlumbingCheck {
    public static void main(String[] a) throws Exception {
        String line = java.nio.file.Files.readAllLines(java.nio.file.Path.of(a[0])).get(0);
        String json = line.substring(line.indexOf('\t') + 1);
        JsonParserRowDataDeserializationSchema d = Plumbing.deserializer();
        d.open(null);
        RowData e = d.deserialize(json.getBytes(StandardCharsets.UTF_8));
        String t = json.replaceAll(".*\"event_time\": \"(\\d+)\".*", "$1");
        if (Plumbing.eventTime(e) != Long.parseLong(t)) throw new AssertionError("eventTime " + Plumbing.eventTime(e) + " vs " + t);
        if (!json.contains("\"ad_id\": \"" + e.getString(Plumbing.AD_ID) + "\"")) throw new AssertionError("ad_id");
        if (!json.contains("\"event_type\": \"" + e.getString(Plumbing.EVENT_TYPE) + "\"")) throw new AssertionError("event_type");
        if (!"1.2.3.4".equals(e.getString(Plumbing.IP_ADDRESS).toString())) throw new AssertionError("ip_address");
        Plumbing.SqlWatermark g = new Plumbing.SqlWatermark();
        long[] last = {Long.MIN_VALUE};
        WatermarkOutput out = new WatermarkOutput() {
            public void emitWatermark(Watermark w) { last[0] = w.getTimestamp(); }
            public void markIdle() {}
            public void markActive() {}
        };
        g.onPeriodicEmit(out);
        if (last[0] != Long.MIN_VALUE) throw new AssertionError("watermark before any event");
        long t0 = Plumbing.eventTime(e);
        g.onEvent(e, t0, out); g.onEvent(e, t0 - 3000, out); g.onPeriodicEmit(out);
        if (last[0] != t0 - 4000) throw new AssertionError("watermark " + last[0]);
        Map<String, String> args = new HashMap<>(); args.put("input-topic", "x"); args.put("stop-offsets", "0:10,1:20");
        java.lang.reflect.Method m = Plumbing.class.getDeclaredMethod("stopAt", Map.class); m.setAccessible(true);
        Object init = m.invoke(null, args);
        String camp = "";
        if (a.length > 2) {
            Map<String, String> ca = new HashMap<>(); ca.put("campaigns-conf", a[1]);
            Map<String, String> c = Plumbing.campaigns(ca);
            Map<String, String> want = new HashMap<>();
            for (String l : java.nio.file.Files.readAllLines(java.nio.file.Path.of(a[2])).subList(1, 1001)) {
                String[] x = l.split(","); want.put(x[0], x[1]);
            }
            if (!c.equals(want)) throw new AssertionError("campaigns() differs from the CSV: " + c.size() + " rows");
            camp = ", campaigns() = the CSV (" + c.size() + " ads)";
        }
        System.out.println("PLUMBING-CHECK OK: JSON decoding (event_time string -> BIGINT " + t0 + "), eventTime, watermark = max - 4 s ("
            + last[0] + "), stop-offsets -> " + init.getClass().getSimpleName() + camp);
    }
}
