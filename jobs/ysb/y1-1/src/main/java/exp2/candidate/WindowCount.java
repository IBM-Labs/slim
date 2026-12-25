// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * The 10-s tumbling COUNT per (campaign, window), keyed by campaign_id. Per open window, per local key group, a dense
 * long[] of counts indexed by the campaign's OwnedState code (its index within the key group's dictionary), with a
 * HashMap fallback for indexes past {@link #DENSE}. OwnedState entries: (part = window end, id = campaign code) ->
 * count. A window fires when the watermark reaches its end - 1 (Flink's window semantics): its rows are emitted and
 * its part is dropped. Partial counts for a window that has already fired are late and dropped, as Flink's window
 * drops late records.
 */
final class WindowCount extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<Tuple3<String, Long, Long>, RowData> {

    private static final int DENSE = 1 << 12;
    private static final int SHIFT = 40; // OwnedState's dictionary code: (keyGroup << SHIFT) | index

    /** Open windows by end: [local key group][code index] -> count. */
    private transient TreeMap<Long, Win> windows;
    private transient int start, groups;
    private transient long watermark;
    /** Per local key group, the watermark up to which its windows have fired (checkpointed: entry (FIRED, 0)). */
    private transient long[] fired;
    private static final long FIRED = Long.MIN_VALUE;
    private transient OwnedState st;

    private static final class Win {
        final long[][] dense;
        final HashMap<Long, Long> sparse = new HashMap<>();

        Win(int groups) {
            dense = new long[groups][];
        }

        long get(int g, long n) {
            if (n < DENSE) {
                long[] a = dense[g];
                return a == null || n >= a.length ? 0 : a[(int) n];
            }
            Long v = sparse.get(((long) g << 32) | n);
            return v == null ? 0 : v;
        }

        void add(int g, long n, long v) {
            if (n < DENSE) {
                long[] a = dense[g];
                if (a == null || n >= a.length) {
                    a = dense[g] = a == null ? new long[Math.max(16, (int) n + 1)]
                        : Arrays.copyOf(a, Math.max(a.length * 2, (int) n + 1));
                }
                a[(int) n] += v;
            } else {
                sparse.merge(((long) g << 32) | n, v, Long::sum);
            }
        }
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        org.apache.flink.runtime.state.KeyGroupRange range =
            org.apache.flink.runtime.state.KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        start = range.getStartKeyGroup();
        groups = range.getNumberOfKeyGroups();
        windows = new TreeMap<>();
        watermark = Long.MIN_VALUE;
        fired = new long[groups];
        Arrays.fill(fired, Long.MIN_VALUE);
        st = OwnedState.create(this, "window_counter", new OwnedState.Codec() {
            @Override
            public boolean write(int keyGroup, long part, long id, DataOutputView out) throws IOException {
                if (part == FIRED) {
                    out.writeLong(fired[keyGroup - start]);
                    return true;
                }
                Win w = windows.get(part);
                if (w == null) {
                    return false;
                }
                out.writeLong(w.get(keyGroup - start, id & ((1L << SHIFT) - 1)));
                return true;
            }

            @Override
            public void read(int keyGroup, long part, long id, DataInputView in) throws IOException {
                if (part == FIRED) {
                    fired[keyGroup - start] = in.readLong();
                    return;
                }
                windows.computeIfAbsent(part, k -> new Win(groups))
                    .add(keyGroup - start, id & ((1L << SHIFT) - 1), in.readLong());
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Tuple3<String, Long, Long>> record) {
        Tuple3<String, Long, Long> p = record.getValue();
        long end = p.f1;
        int g = st.currentKeyGroup() - start;
        if (end - 1 <= watermark || end - 1 <= fired[g]) {
            return; // the window has fired: late, dropped as Flink's window does
        }
        long code = st.code(p.f0);
        windows.computeIfAbsent(end, k -> new Win(groups))
            .add(g, code & ((1L << SHIFT) - 1), p.f2);
        st.changed(end, code);
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long wm = mark.getTimestamp();
        if (wm > watermark) {
            watermark = wm;
            Iterator<Map.Entry<Long, Win>> it = windows.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Long, Win> e = it.next();
                long end = e.getKey();
                if (end - 1 > wm) {
                    break;
                }
                emit(end, e.getValue());
                it.remove();
                st.dropPart(end);
                for (int g = 0; g < groups; g++) {
                    fired[g] = end - 1;
                    st.changedIn(g + start, FIRED, 0);
                }
            }
        }
        super.processWatermark(mark);
    }

    private void emit(long end, Win w) {
        TimestampData we = TimestampData.fromEpochMillis(end);
        for (int g = 0; g < groups; g++) {
            long[] a = w.dense[g];
            if (a == null) {
                continue;
            }
            for (int n = 0; n < a.length; n++) {
                if (a[n] != 0) {
                    row(((long) (g + start) << SHIFT) | n, we, a[n]);
                }
            }
        }
        for (Map.Entry<Long, Long> e : w.sparse.entrySet()) {
            long k = e.getKey();
            int g = (int) (k >>> 32);
            row(((long) (g + start) << SHIFT) | (k & 0xffffffffL), we, e.getValue());
        }
    }

    private void row(long code, TimestampData we, long cnt) {
        output.collect(new StreamRecord<>(GenericRowData.of(StringData.fromString(st.string(code)), we, cnt)));
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }
}
