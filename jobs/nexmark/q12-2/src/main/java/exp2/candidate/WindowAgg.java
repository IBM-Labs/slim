// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;

import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;

/**
 * Keyed by bidder: COUNT(*) per (bidder, 10 s processing-time window). One open-addressing bidder -> count map per
 * open window (normally one or two), checkpointed through OwnedState as (part = window start, id = bidder) -> count.
 * A window fires on the processing-time clock at its end; its rows are emitted, the map dropped and the part dropped
 * from the snapshot. A partial count tagged with a window that has already fired here goes to the window open now,
 * which is the window its records reach this operator in.
 */
final class WindowAgg extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData>, BoundedOneInput {

    private static final long WINDOW = PreAgg.WINDOW;
    private transient TreeMap<Long, LongLongMap> windows;
    /** Windows below this start have fired. */
    private transient long firedBelow;
    private static final long IDLE = 3_000L;
    private transient long lastInput;
    private transient OwnedState st;
    private transient StreamRecord<RowData> out;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        windows = new TreeMap<>();
        firedBelow = Long.MIN_VALUE;
        out = new StreamRecord<>(null);
        st = OwnedState.create(this, "window_count", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                LongLongMap m = windows.get(part);
                long c = m == null ? -1 : m.get(id);
                if (c < 0) return false;
                o.writeLong(c);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                window(part).add(id, in.readLong());
            }
        });
    }

    @Override
    public void open() throws Exception {
        super.open();
        lastInput = getProcessingTimeService().getCurrentProcessingTime();
        idleCheck(lastInput);
        for (long w : windows.keySet().toArray(new Long[0])) {
            schedule(w);
        }
    }

    /**
     * Input idle for IDLE ms (the pre-aggregation sends every second while bids arrive): close the open windows now,
     * so their rows are committed by the next checkpoint even when the input stops without an end-of-input signal
     * (a bounded source after a rescale). Later records go to the next window.
     */
    private void idleCheck(long now) {
        getProcessingTimeService().registerTimer(now + PreAgg.FLUSH, t -> {
            long n = getProcessingTimeService().getCurrentProcessingTime();
            if (n - lastInput > IDLE && !windows.isEmpty()) {
                for (long w : windows.keySet().toArray(new Long[0])) {
                    fire(w);
                }
            }
            idleCheck(n);
        });
    }

    private LongLongMap window(long w) {
        LongLongMap m = windows.get(w);
        if (m == null) {
            m = new LongLongMap(1 << 14);
            windows.put(w, m);
        }
        return m;
    }

    private void schedule(long w) {
        long now = getProcessingTimeService().getCurrentProcessingTime();
        getProcessingTimeService().registerTimer(Math.max(now, w + WINDOW), t -> fire(w));
    }

    @Override
    public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) {
        Tuple3<Long, Long, Long> p = r.getValue();
        long w = p.f2;
        long now = getProcessingTimeService().getCurrentProcessingTime();
        lastInput = now;
        if (w < firedBelow) {
            w = Math.max(firedBelow, now - Math.floorMod(now, WINDOW));
        }
        LongLongMap m = windows.get(w);
        if (m == null) {
            m = window(w);
            schedule(w);
        }
        long bidder = p.f0;
        m.add(bidder, p.f1);
        st.changed(w, bidder);
    }

    private void fire(long w) {
        LongLongMap m = windows.remove(w);
        firedBelow = Math.max(firedBelow, w + WINDOW);
        if (m == null) return;
        TimestampData start = TimestampData.fromEpochMillis(w);
        TimestampData end = TimestampData.fromEpochMillis(w + WINDOW);
        long[] k = m.keys, v = m.vals;
        for (int i = 0; i < k.length; i++) {
            if (!m.isEmptyKey(i)) {
                GenericRowData row = new GenericRowData(4);
                row.setField(0, k[i]);
                row.setField(1, v[i]);
                row.setField(2, start);
                row.setField(3, end);
                out.replace(row);
                output.collect(out);
            }
        }
        st.dropPart(w);
    }

    @Override
    public void snapshotState(StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        st.snapshot();
    }

    @Override
    public void endInput() {
        for (Map.Entry<Long, LongLongMap> e : windows.entrySet().toArray(new Map.Entry[0])) {
            fire(e.getKey());
        }
    }
}
