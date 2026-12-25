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
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

import java.io.IOException;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * Keyed by campaign_id: merges partial counts per (window_start, campaign code) in heap slots, one open-addressing
 * code -> count table per open window, checkpointed through {@link OwnedState} as entries (part = window_start,
 * id = campaign code from the OwnedState dictionary). A watermark past a window's end emits its rows, frees the slot
 * and drops the part. Partials of a window that has already fired are dropped, as Flink's windows drop late records.
 */
final class WindowCount extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<Tuple3<String, Long, Long>, RowData>, BoundedOneInput {

    private transient TreeMap<Long, LongLongMap> open;
    private transient OwnedState st;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        open = new TreeMap<>();
        st = OwnedState.create(this, "window-counts", new OwnedState.Codec() {
            @Override
            public boolean write(int keyGroup, long part, long id, DataOutputView out) throws IOException {
                LongLongMap m = open.get(part);
                if (m == null || !m.contains(id)) {
                    return false;
                }
                out.writeLong(m.get(id));
                return true;
            }

            @Override
            public void read(int keyGroup, long part, long id, DataInputView in) throws IOException {
                open.computeIfAbsent(part, p -> new LongLongMap()).add(id, in.readLong());
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Tuple3<String, Long, Long>> element) {
        Tuple3<String, Long, Long> p = element.getValue();
        long start = p.f1;
        if (start + Y1Job.SIZE - 1 <= getCurrentWatermark()) {
            return; // window already fired: dropped, as Flink's window operator does
        }
        long code = st.code(p.f0);
        LongLongMap m = open.get(start);
        if (m == null) {
            m = new LongLongMap();
            open.put(start, m);
        }
        m.add(code, p.f2);
        st.changed(start, code);
    }

    private long getCurrentWatermark() {
        return currentWatermark;
    }

    private long currentWatermark = Long.MIN_VALUE;

    /** End of input closes every open window (as the final watermark does), also if no final watermark follows. */
    @Override
    public void endInput() {
        fire(Long.MAX_VALUE);
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        fire(mark.getTimestamp());
        super.processWatermark(mark);
    }

    private void fire(long wm) {
        Iterator<Map.Entry<Long, LongLongMap>> it = open.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Long, LongLongMap> e = it.next();
            long start = e.getKey();
            if (start + Y1Job.SIZE - 1 > wm) {
                break;
            }
            TimestampData end = TimestampData.fromEpochMillis(start + Y1Job.SIZE);
            LongLongMap m = e.getValue();
            for (int i = 0; i < m.keys.length; i++) {
                if (m.used[i]) {
                    output.collect(new StreamRecord<>(GenericRowData.of(
                        StringData.fromString(st.string(m.keys[i])), end, m.vals[i])));
                }
            }
            it.remove();
            st.dropPart(start);
        }
        currentWatermark = Math.max(currentWatermark, wm);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }

    /** Open-addressing long -> long table (linear probing). */
    static final class LongLongMap {
        long[] keys = new long[256];
        long[] vals = new long[256];
        boolean[] used = new boolean[256];
        int size;

        private int slot(long k) {
            int mask = keys.length - 1;
            int i = (int) (mix(k) & mask);
            while (used[i] && keys[i] != k) {
                i = (i + 1) & mask;
            }
            return i;
        }

        private static long mix(long k) {
            k *= 0x9E3779B97F4A7C15L;
            return k ^ (k >>> 29);
        }

        boolean contains(long k) {
            return used[slot(k)];
        }

        long get(long k) {
            return vals[slot(k)];
        }

        void add(long k, long d) {
            int i = slot(k);
            if (!used[i]) {
                used[i] = true;
                keys[i] = k;
                vals[i] = 0;
                if (++size * 2 > keys.length) {
                    vals[i] = d;
                    grow();
                    return;
                }
            }
            vals[i] += d;
        }

        private void grow() {
            long[] ok = keys, ov = vals;
            boolean[] ou = used;
            keys = new long[ok.length * 2];
            vals = new long[ok.length * 2];
            used = new boolean[ok.length * 2];
            for (int j = 0; j < ok.length; j++) {
                if (ou[j]) {
                    int i = slot(ok[j]);
                    used[i] = true;
                    keys[i] = ok[j];
                    vals[i] = ov[j];
                }
            }
        }
    }
}
