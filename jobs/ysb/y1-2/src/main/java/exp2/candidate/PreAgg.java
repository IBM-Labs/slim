// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import java.util.HashMap;
import java.util.Map;

/**
 * Pre-filter and pre-aggregation before the shuffle (stateless across checkpoints: everything is flushed before each
 * barrier). Keeps a few window slots, each a dense long[] of counts indexed by a dense campaign index built from the
 * static campaigns table (a pure function of the table, re-read on every start).
 */
final class PreAgg extends AbstractStreamOperator<Tuple3<String, Long, Long>>
    implements OneInputStreamOperator<RowData, Tuple3<String, Long, Long>>, BoundedOneInput {

    private static final int SLOTS = 4;
    static final boolean FLUSH_EACH = false;
    private final Map<String, String> args;
    private transient HashMap<String, Integer> adToCampaign;
    private transient String[] campaignNames;
    private transient long[] slotStart;
    private transient long[][] counts;
    private transient boolean[] used;
    private transient int lastSlot;
    private transient Tuple3<String, Long, Long> out;
    private transient StreamRecord<Tuple3<String, Long, Long>> rec;

    PreAgg(Map<String, String> args) {
        this.args = args;
    }

    @Override
    public void open() throws Exception {
        super.open();
        Map<String, String> table = Plumbing.campaigns(args);
        HashMap<String, Integer> idx = new HashMap<>();
        adToCampaign = new HashMap<>(table.size() * 2);
        for (Map.Entry<String, String> e : table.entrySet()) {
            Integer c = idx.get(e.getValue());
            if (c == null) {
                c = idx.size();
                idx.put(e.getValue(), c);
            }
            adToCampaign.put(e.getKey(), c);
        }
        campaignNames = new String[idx.size()];
        for (Map.Entry<String, Integer> e : idx.entrySet()) {
            campaignNames[e.getValue()] = e.getKey();
        }
        slotStart = new long[SLOTS];
        counts = new long[SLOTS][campaignNames.length];
        used = new boolean[SLOTS];
        out = new Tuple3<>();
        rec = new StreamRecord<>(out);
    }

    private static boolean isView(StringData s) {
        // "view" is the only event type of length 4 among view/click/purchase; compare fully anyway
        return "view".equals(s.toString());
    }

    @Override
    public void processElement(StreamRecord<RowData> element) {
        RowData r = element.getValue();
        if (!isView(r.getString(Plumbing.EVENT_TYPE))) {
            return;
        }
        Integer c = adToCampaign.get(r.getString(Plumbing.AD_ID).toString());
        if (c == null) {
            return; // inner join: ad without campaign
        }
        long ts = r.getLong(Plumbing.EVENT_TIME);
        long start = ts - Math.floorMod(ts, Y1Job.SIZE);
        int s = lastSlot;
        if (!used[s] || slotStart[s] != start) {
            s = -1;
            for (int i = 0; i < SLOTS; i++) {
                if (used[i] && slotStart[i] == start) {
                    s = i;
                    break;
                }
            }
            if (s < 0) {
                for (int i = 0; i < SLOTS; i++) {
                    if (!used[i]) {
                        s = i;
                        break;
                    }
                }
                if (s < 0) {
                    // all slots busy: flush the oldest window's partials and reuse its slot
                    s = 0;
                    for (int i = 1; i < SLOTS; i++) {
                        if (slotStart[i] < slotStart[s]) {
                            s = i;
                        }
                    }
                    flushSlot(s);
                }
                used[s] = true;
                slotStart[s] = start;
            }
            lastSlot = s;
        }
        counts[s][c]++;
        if (FLUSH_EACH) {
            flushSlot(s);
        }
    }

    private void flushSlot(int s) {
        long[] cs = counts[s];
        long start = slotStart[s];
        for (int c = 0; c < cs.length; c++) {
            if (cs[c] != 0) {
                out.f0 = campaignNames[c];
                out.f1 = start;
                out.f2 = cs[c];
                output.collect(rec.replace(out, start));
                cs[c] = 0;
            }
        }
        used[s] = false;
    }

    private void flushAll() {
        for (int s = 0; s < SLOTS; s++) {
            if (used[s]) {
                flushSlot(s);
            }
        }
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        flushAll();
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        super.prepareSnapshotPreBarrier(checkpointId);
        flushAll();
    }

    @Override
    public void endInput() {
        flushAll();
    }
}
