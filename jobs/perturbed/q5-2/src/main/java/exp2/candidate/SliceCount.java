// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * Keyed by auction. Class slice_count: per 2 s slice an open-addressing map auction -> count, entries
 * (part = slice / 2000, id = auction) in OwnedState; a slice is dropped (dropPart) once the last of its 5 HOP windows
 * has fired. A record whose slice is already retired is dropped, as Flink's window drops a late record from fired
 * windows (added to a live slice, it only reaches the windows that have not fired yet). On a watermark, every window
 * [e - 10 s, e) with e - 1 <= watermark fires: the 5 slices are summed per auction, and the local maximum with its
 * tied auctions goes downstream as {start, max, auction...}, stamped e - 1.
 */
final class SliceCount extends AbstractStreamOperator<long[]> implements OneInputStreamOperator<long[], long[]> {
    static final long SLICE = 2000, SIZE = 10000;
    private static final long META = Long.MIN_VALUE;
    private static final long NONE = Long.MIN_VALUE / 2;

    private transient TreeMap<Long, LongIntMap> slices;
    /** Every window with end <= firedUpTo has fired. Checkpointed as entry (META, 0) of every local key group. */
    private transient long firedUpTo;
    private transient OwnedState st;
    private transient KeyGroupRange range;
    private transient LongIntMap sum;
    private transient StreamRecord<long[]> out;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        range = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
            getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        slices = new TreeMap<>();
        firedUpTo = NONE;
        sum = new LongIntMap(1 << 12);
        out = new StreamRecord<>(null);
        st = OwnedState.create(this, "slice_count", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                if (part == META) {
                    o.writeLong(firedUpTo);
                    return true;
                }
                LongIntMap m = slices.get(part * SLICE);
                int c = m == null ? 0 : m.get(id);
                if (c == 0) {
                    return false;
                }
                o.writeInt(c);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == META) {
                    firedUpTo = Math.max(firedUpTo, in.readLong());
                    return;
                }
                slices.computeIfAbsent(part * SLICE, k -> new LongIntMap(1 << 10)).put(id, in.readInt());
            }
        });
        // slices restored from a key group whose meta says they are retired cannot exist (dropped before)
    }

    @Override
    public void processElement(StreamRecord<long[]> r) throws Exception {
        long[] v = r.getValue();
        long s = v[1];
        if (s + SIZE <= firedUpTo) {
            return; // every window of the slice has fired: late, dropped as Flink drops it
        }
        LongIntMap m = slices.get(s);
        if (m == null) {
            m = new LongIntMap(1 << 10);
            slices.put(s, m);
        }
        m.add(v[0], (int) v[2]);
        st.changed(s / SLICE, v[0]);
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long w = mark.getTimestamp();
        if (!slices.isEmpty()) {
            long upTo = w == Long.MAX_VALUE ? Long.MAX_VALUE : Math.floorDiv(w + 1, SLICE) * SLICE;
            long minS = slices.firstKey();
            long maxS = slices.lastKey();
            long e = Math.max(firedUpTo + SLICE, minS + SLICE);
            long last = Math.min(upTo, maxS + SIZE);
            for (; e <= last; e += SLICE) {
                fire(e);
            }
            Iterator<Map.Entry<Long, LongIntMap>> it = slices.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Long, LongIntMap> x = it.next();
                if (x.getKey() + SIZE <= upTo) {
                    it.remove();
                    st.dropPart(x.getKey() / SLICE);
                } else {
                    break;
                }
            }
            if (upTo > firedUpTo) {
                firedUpTo = upTo;
            }
        } else if (w != Long.MAX_VALUE) {
            long upTo = Math.floorDiv(w + 1, SLICE) * SLICE;
            if (upTo > firedUpTo) {
                firedUpTo = upTo;
            }
        }
        super.processWatermark(mark);
    }

    private void fire(long end) {
        long start = end - SIZE;
        LongIntMap only = null;
        int nSlices = 0;
        sum.clear();
        for (Map.Entry<Long, LongIntMap> x : slices.subMap(start, true, end, false).entrySet()) {
            LongIntMap m = x.getValue();
            nSlices++;
            only = m;
            long[] k = m.keys;
            int[] c = m.vals;
            for (int i = 0; i < k.length; i++) {
                if (k[i] != LongIntMap.EMPTY) {
                    sum.add(k[i], c[i]);
                }
            }
        }
        if (nSlices == 0) {
            return;
        }
        LongIntMap src = sum;
        int max = 0;
        int ties = 0;
        long[] k = src.keys;
        int[] c = src.vals;
        for (int i = 0; i < k.length; i++) {
            if (k[i] != LongIntMap.EMPTY) {
                if (c[i] > max) {
                    max = c[i];
                    ties = 1;
                } else if (c[i] == max) {
                    ties++;
                }
            }
        }
        if (max == 0) {
            return;
        }
        long[] p = new long[2 + ties];
        p[0] = start;
        p[1] = max;
        int j = 2;
        for (int i = 0; i < k.length; i++) {
            if (k[i] != LongIntMap.EMPTY && c[i] == max) {
                p[j++] = k[i];
            }
        }
        output.collect(out.replace(p, end - 1));
    }

    @Override
    public void snapshotState(org.apache.flink.runtime.state.StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        for (int kg = range.getStartKeyGroup(); kg <= range.getEndKeyGroup(); kg++) {
            st.changedIn(kg, META, 0);
        }
        st.snapshot();
    }
}
