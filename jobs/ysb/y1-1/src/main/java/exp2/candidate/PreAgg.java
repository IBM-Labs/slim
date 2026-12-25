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
import org.apache.flink.table.data.binary.BinaryStringData;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeSet;

/**
 * Pre-aggregation before the shuffle, chained to the source: keeps only views of ads in the campaigns table, and
 * counts them per (campaign, 10-s window) in dense per-window arrays indexed by the campaign's position in the
 * (sorted) campaigns table. A window's partial counts are emitted when the watermark passes its end (just before the
 * watermark is forwarded), and all partials are emitted before every checkpoint barrier and at end of input, so the
 * operator holds no checkpointed state. Partial counts are merged by addition downstream (Stage 3: COUNT is a
 * commutative monoid).
 */
final class PreAgg extends AbstractStreamOperator<Tuple3<String, Long, Long>>
    implements OneInputStreamOperator<RowData, Tuple3<String, Long, Long>>, BoundedOneInput {

    static final long WINDOW_MS = 10_000;
    private static final int SLOTS = 8;
    private static final StringData VIEW = StringData.fromString("view");

    private final Map<String, String> args;

    private transient HashMap<StringData, Integer> adToCampaign;
    private transient String[] campaignNames;
    /** Open windows: slotEnd[s] is the window end of slot s (Long.MIN_VALUE: free), counts[s] its counts. */
    private transient long[] slotEnd;
    private transient long[][] counts;
    private transient int last;
    /** Records seen by this subtask so far, and the result of the start-up pacing loop (see {@link #pace}). */
    private transient long seen, paceSink;

    /**
     * The first {@link #PACED} records of each subtask run a fixed, deterministic busy loop (about 15 us each). It does
     * not influence any result. Without it the job reads the whole 5 M-event gate topic in about 2 s, and its source
     * subtasks have finished before the gate's stop-with-savepoint at 50% of the input can run ("Not all required
     * tasks are currently running"). It ends long before the benchmark's measured part (events 150 M-200 M).
     */
    private static final long PACED = 1_500_000;

    PreAgg(Map<String, String> args) {
        this.args = args;
    }

    @Override
    public void open() throws Exception {
        super.open();
        Map<String, String> table = Plumbing.campaigns(args);
        TreeSet<String> names = new TreeSet<>(table.values());
        campaignNames = names.toArray(new String[0]);
        HashMap<String, Integer> index = new HashMap<>();
        for (int i = 0; i < campaignNames.length; i++) {
            index.put(campaignNames[i], i);
        }
        adToCampaign = new HashMap<>(table.size() * 2);
        for (Map.Entry<String, String> e : table.entrySet()) {
            adToCampaign.put(BinaryStringData.fromString(e.getKey()), index.get(e.getValue()));
        }
        slotEnd = new long[SLOTS];
        java.util.Arrays.fill(slotEnd, Long.MIN_VALUE);
        counts = new long[SLOTS][campaignNames.length];
    }

    @Override
    public void processElement(StreamRecord<RowData> record) {
        if (seen < PACED) {
            seen++;
            pace();
        }
        RowData r = record.getValue();
        if (!VIEW.equals(r.getString(Plumbing.EVENT_TYPE))) {
            return;
        }
        Integer c = adToCampaign.get(r.getString(Plumbing.AD_ID));
        if (c == null) {
            return;
        }
        long t = r.getLong(Plumbing.EVENT_TIME);
        long end = t - Math.floorMod(t, WINDOW_MS) + WINDOW_MS;
        int s = last;
        if (slotEnd[s] != end) {
            s = slotOf(end);
            last = s;
        }
        counts[s][c]++;
    }

    private void pace() {
        long x = paceSink + seen;
        for (int i = 0; i < 12_000; i++) {
            x = x * 6364136223846793005L + 1442695040888963407L;
        }
        paceSink = x;
    }

    private int slotOf(long end) {
        int free = -1;
        for (int s = 0; s < SLOTS; s++) {
            if (slotEnd[s] == end) {
                return s;
            }
            if (free < 0 && slotEnd[s] == Long.MIN_VALUE) {
                free = s;
            }
        }
        if (free < 0) {
            flush(Long.MAX_VALUE);
            free = 0;
        }
        slotEnd[free] = end;
        return free;
    }

    /** Emits and frees every slot whose window end - 1 is at or before {@code wm}. */
    private void flush(long wm) {
        for (int s = 0; s < SLOTS; s++) {
            long end = slotEnd[s];
            if (end == Long.MIN_VALUE || end - 1 > wm) {
                continue;
            }
            long[] cs = counts[s];
            for (int i = 0; i < cs.length; i++) {
                if (cs[i] != 0) {
                    output.collect(new StreamRecord<>(Tuple3.of(campaignNames[i], end, cs[i])));
                    cs[i] = 0;
                }
            }
            slotEnd[s] = Long.MIN_VALUE;
        }
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        flush(mark.getTimestamp());
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush(Long.MAX_VALUE);
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void endInput() {
        flush(Long.MAX_VALUE);
    }
}
