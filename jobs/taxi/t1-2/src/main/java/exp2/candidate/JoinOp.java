// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.io.IOException;
import java.util.HashMap;

/**
 * The join, keyed by page = trip >> 6. Per trip: 2 seen bits (pickup, dropoff) in a per-page pair of longs, and the
 * pending side's tagged value until the partner arrives (stored in the page's OwnedState entry) (summary_join's (p, d) under unique_pickup/unique_dropoff).
 * Joined rows are pre-aggregated per pu_zone and flushed as (zone, count, sum, nonNullFares) deltas before every
 * barrier and at end of input, so the partials need no state.
 *
 * <p>Input: (trip, tag), tag = value << 2 | null << 1 | side (side 0 pickup: pu_zone; side 1 dropoff: fare).
 */
final class JoinOp extends AbstractStreamOperator<Tuple4<Long, Long, Long, Long>>
    implements OneInputStreamOperator<Tuple2<Long, Long>, Tuple4<Long, Long, Long, Long>>, BoundedOneInput {

    static final long NULL_ZONE = Long.MIN_VALUE;
    /** Pages below this index live in the dense array (2 longs per page). */
    private static final int DENSE_PAGES = 1 << 22;
    /** One OwnedState entry per page: its seen bits and the pending values of its open trips. */
    private static final long PART_SEEN = 0;

    private transient long[] seen;
    private transient HashMap<Long, long[]> seenFallback;
    private transient LongLongMap pending;
    private transient OwnedState st;

    // partial aggregate per zone (not state: flushed before every barrier)
    private transient long[] pCount, pSum, pNn;
    private transient boolean[] pDirty;
    private transient int[] dirtyList;
    private transient int nDirty;
    private transient HashMap<Long, long[]> pFallback;
    private transient Tuple4<Long, Long, Long, Long> outT;
    private transient StreamRecord<Tuple4<Long, Long, Long, Long>> outR;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        seen = new long[2 * DENSE_PAGES];
        seenFallback = new HashMap<>();
        pending = new LongLongMap(1 << 16);
        pCount = new long[1024];
        pSum = new long[1024];
        pNn = new long[1024];
        pDirty = new boolean[1024];
        dirtyList = new int[1024];
        pFallback = new HashMap<>();
        outT = new Tuple4<>();
        outR = new StreamRecord<>(outT);
        st = OwnedState.create(this, "join", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                long a, b;
                if (id >= 0 && id < DENSE_PAGES) {
                    a = seen[2 * (int) id];
                    b = seen[2 * (int) id + 1];
                } else {
                    long[] p = seenFallback.get(id);
                    if (p == null) return false;
                    a = p[0];
                    b = p[1];
                }
                out.writeLong(a);
                out.writeLong(b);
                // the pending values of the page's trips with exactly one side seen, in bit order
                long open = a ^ b;
                while (open != 0) {
                    int off = Long.numberOfTrailingZeros(open);
                    open &= open - 1;
                    int i = pending.find((id << 6) | off);
                    out.writeLong(pending.valAt(i));
                }
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                long a = in.readLong(), b = in.readLong();
                if (id >= 0 && id < DENSE_PAGES) {
                    seen[2 * (int) id] = a;
                    seen[2 * (int) id + 1] = b;
                } else {
                    seenFallback.put(id, new long[] {a, b});
                }
                long open = a ^ b;
                while (open != 0) {
                    int off = Long.numberOfTrailingZeros(open);
                    open &= open - 1;
                    pending.put((id << 6) | off, in.readLong());
                }
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Tuple2<Long, Long>> r) throws Exception {
        long trip = r.getValue().f0;
        long tag = r.getValue().f1;
        int side = (int) (tag & 1);
        long page = trip >> 6;
        long bit = 1L << (trip & 63);
        long[] arr;
        int idx;
        if (page >= 0 && page < DENSE_PAGES) {
            arr = seen;
            idx = 2 * (int) page + side;
        } else {
            arr = seenFallback.computeIfAbsent(page, k -> new long[2]);
            idx = side;
        }
        long w = arr[idx];
        if ((w & bit) != 0) {
            throw new IllegalStateException("guard: " + (side == 0 ? "unique_pickup" : "unique_dropoff")
                + ": second " + (side == 0 ? "pickup" : "dropoff") + " of trip " + trip);
        }
        arr[idx] = w | bit;
        st.changed(PART_SEEN, page);
        boolean other = (arr[idx ^ 1] & bit) != 0;
        if (!other) {
            pending.put(trip, tag);
            return;
        }
        int i = pending.find(trip);
        if (i < 0) {
            // both sides seen but no pending value: impossible unless state was lost
            throw new IllegalStateException("join: partner of trip " + trip + " missing");
        }
        long ptag = pending.valAt(i);
        pending.removeAt(i);
        long zTag = side == 0 ? tag : ptag;
        long fTag = side == 0 ? ptag : tag;
        long zone = (zTag & 2) != 0 ? NULL_ZONE : zTag >> 2;
        boolean fareNull = (fTag & 2) != 0;
        long fare = fareNull ? 0 : fTag >> 2;
        add(zone, fare, fareNull ? 0 : 1);
    }

    private void add(long zone, long fare, long nn) {
        if (zone >= 0 && zone < 1024) {
            int z = (int) zone;
            pCount[z]++;
            pSum[z] += fare;
            pNn[z] += nn;
            if (!pDirty[z]) {
                pDirty[z] = true;
                dirtyList[nDirty++] = z;
            }
        } else {
            long[] p = pFallback.computeIfAbsent(zone, k -> new long[3]);
            p[0]++;
            p[1] += fare;
            p[2] += nn;
        }
    }

    private void emit(long zone, long c, long s, long nn) {
        outT.f0 = zone;
        outT.f1 = c;
        outT.f2 = s;
        outT.f3 = nn;
        output.collect(outR);
    }

    private void flush() {
        for (int k = 0; k < nDirty; k++) {
            int z = dirtyList[k];
            emit(z, pCount[z], pSum[z], pNn[z]);
            pCount[z] = 0;
            pSum[z] = 0;
            pNn[z] = 0;
            pDirty[z] = false;
        }
        nDirty = 0;
        if (!pFallback.isEmpty()) {
            for (java.util.Map.Entry<Long, long[]> e : pFallback.entrySet()) {
                long[] p = e.getValue();
                emit(e.getKey(), p[0], p[1], p[2]);
            }
            pFallback.clear();
        }
    }

    /** Pending output is also flushed on every watermark, so it never waits for a barrier or the end of input. */
    @Override
    public void processWatermark(Watermark mark) throws Exception {
        flush();
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }

    @Override
    public void endInput() {
        flush();
    }
}
