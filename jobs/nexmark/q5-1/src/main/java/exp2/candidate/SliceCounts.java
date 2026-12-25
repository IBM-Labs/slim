// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Keyed by auction: one count per (auction, 2 s slice) in a ring of open-addressing slice tables on the heap,
 * snapshotted through OwnedState as (part = slice, id = auction) -> count. When the watermark passes a HOP window's
 * end, sums its 5 slices per auction and emits the local (window end, maxn, auction) for every auction at the local
 * max; a slice is dropped once the last window using it has fired. Entry (-1, 0) of each key group holds the end of
 * the last closed window, so a restore never fires a window twice.
 */
final class SliceCounts extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
        implements OneInputStreamOperator<Tuple3<Long, Long, Integer>, Tuple3<Long, Long, Long>> {
    static final long SLICE = PreAgg.SLICE;
    static final int SLICES_PER_WINDOW = 5;
    static final long NONE = Long.MIN_VALUE / 4;

    private transient Map<Long, LongIntMap> slices;
    private transient long closedEnd;
    private transient OwnedState st;
    private transient LongIntMap scratch;
    private transient StreamRecord<Tuple3<Long, Long, Long>> out;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        slices = new HashMap<>();
        closedEnd = NONE;
        st = OwnedState.create(this, "slices", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                if (part == -1) {
                    o.writeLong(closedEnd);
                    return true;
                }
                LongIntMap m = slices.get(part);
                if (m == null || !m.contains(id)) return false;
                o.writeInt(m.get(id));
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == -1) {
                    closedEnd = Math.max(closedEnd, in.readLong());
                    return;
                }
                slices.computeIfAbsent(part, p -> new LongIntMap(4096)).add(id, in.readInt());
            }
        });
        scratch = new LongIntMap(1 << 14);
        out = new StreamRecord<>(null);
    }

    @Override
    public void processElement(StreamRecord<Tuple3<Long, Long, Integer>> r) throws Exception {
        Tuple3<Long, Long, Integer> t = r.getValue();
        long s = t.f1;
        // Every window using this slice has already closed: Flink drops the bid from them.
        if ((s + SLICES_PER_WINDOW) * SLICE <= closedEnd) return;
        LongIntMap m = slices.get(s);
        if (m == null) {
            m = new LongIntMap(4096);
            slices.put(s, m);
        }
        long auction = t.f0;
        m.add(auction, t.f2);
        st.changed(s, auction);
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long wm = mark.getTimestamp();
        long newClosed;
        if (wm >= Long.MAX_VALUE - SLICE) {
            long maxS = Long.MIN_VALUE;
            for (long s : slices.keySet()) maxS = Math.max(maxS, s);
            newClosed = slices.isEmpty() ? closedEnd : (maxS + SLICES_PER_WINDOW) * SLICE;
        } else {
            newClosed = Math.floorDiv(wm + 1, SLICE) * SLICE;
        }
        if (newClosed > closedEnd) {
            fire(newClosed);
            closedEnd = newClosed;
            KeyGroupRange kgs = st.keyGroups();
            for (int kg = kgs.getStartKeyGroup(); kg <= kgs.getEndKeyGroup(); kg++) st.changedIn(kg, -1, 0);
        }
        super.processWatermark(mark);
    }

    private void fire(long newClosed) {
        if (slices.isEmpty()) return;
        long minS = Long.MAX_VALUE, maxS = Long.MIN_VALUE;
        for (long s : slices.keySet()) {
            minS = Math.min(minS, s);
            maxS = Math.max(maxS, s);
        }
        long lo = Math.max(closedEnd + SLICE, (minS + 1) * SLICE);
        long hi = Math.min(newClosed, (maxS + SLICES_PER_WINDOW) * SLICE);
        List<Long> atMax = new ArrayList<>();
        for (long end = lo; end <= hi; end += SLICE) {
            long s0 = end / SLICE - SLICES_PER_WINDOW;
            scratch.clear();
            boolean any = false;
            for (long s = s0; s < s0 + SLICES_PER_WINDOW; s++) {
                LongIntMap m = slices.get(s);
                if (m == null || m.size == 0) continue;
                any = true;
                long[] k = m.keys;
                int[] v = m.vals;
                for (int i = 0; i < k.length; i++) if (k[i] != LongIntMap.EMPTY) scratch.add(k[i], v[i]);
            }
            if (!any) continue;
            int max = 0;
            atMax.clear();
            long[] k = scratch.keys;
            int[] v = scratch.vals;
            for (int i = 0; i < k.length; i++) {
                if (k[i] == LongIntMap.EMPTY) continue;
                if (v[i] > max) {
                    max = v[i];
                    atMax.clear();
                    atMax.add(k[i]);
                } else if (v[i] == max) {
                    atMax.add(k[i]);
                }
            }
            for (Long a : atMax) output.collect(out.replace(new Tuple3<>(end, (long) max, a)));
        }
        // Free every slice whose last window has now closed.
        List<Long> dead = new ArrayList<>();
        for (long s : slices.keySet()) if ((s + SLICES_PER_WINDOW) * SLICE <= newClosed) dead.add(s);
        for (Long s : dead) {
            slices.remove(s);
            st.dropPart(s);
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        st.snapshot();
    }
}
