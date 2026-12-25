// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Distinct stage, keyed by (day, side, bucket). Per key a slot of nibble pages (4096 dense ids x 4-bit filter mask per
 * long[256] page, pages indexed by pageNo >> 6) plus a fallback map for ids outside the dense range. Emits, per day,
 * the deltas of the 8 distinct counters (bits newly set) and forwards the bid counters, aggregated; flushed on every
 * watermark, before every barrier and at end of input. A day is retired when the watermark reaches its end.
 * OwnedState entries: (side<<40 | day, pageNo) -> long[256]; (side<<40 | 1<<39 | day, id) -> mask.
 */
final class DistinctStage extends AbstractStreamOperator<Msg> implements OneInputStreamOperator<Msg, Msg>, BoundedOneInput {
    private static final long FB = 1L << 39;

    static final class Slot {
        long[][] pages = new long[4][];
        HashMap<Long, Byte> fb;

        long[] page(long pageNo, boolean create) {
            int i = (int) (pageNo >>> 6);
            if (i >= pages.length) {
                if (!create) return null;
                long[][] n = new long[Math.max(i + 1, pages.length * 2)][];
                System.arraycopy(pages, 0, n, 0, pages.length);
                pages = n;
            }
            long[] p = pages[i];
            if (p == null && create) {
                p = pages[i] = new long[256];
            }
            return p;
        }
    }

    private transient HashMap<Long, Slot> slots;
    private transient HashMap<Long, long[]> pending;
    private transient OwnedState st;
    private transient StreamRecord<Msg> out;

    private Slot slot(long day, int side, int bucket) {
        return slots.computeIfAbsent(day * 128 + side * 64 + bucket, k -> new Slot());
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        slots = new HashMap<>();
        pending = new HashMap<>();
        out = new StreamRecord<>(null);
        st = OwnedState.create(this, "masks", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                int side = (int) (part >>> 40);
                long day = part & (FB - 1);
                if ((part & FB) != 0) {
                    Slot s = slots.get(day * 128 + side * 64 + Msg.bucket(id));
                    Byte m = s == null || s.fb == null ? null : s.fb.get(id);
                    if (m == null) return false;
                    o.writeByte(m);
                    return true;
                }
                Slot s = slots.get(day * 128 + side * 64 + (int) (id & 63));
                long[] p = s == null ? null : s.page(id, false);
                if (p == null) return false;
                for (long w : p) o.writeLong(w);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                int side = (int) (part >>> 40);
                long day = part & (FB - 1);
                if ((part & FB) != 0) {
                    Slot s = slot(day, side, Msg.bucket(id));
                    if (s.fb == null) s.fb = new HashMap<>();
                    s.fb.put(id, in.readByte());
                    return;
                }
                long[] p = slot(day, side, (int) (id & 63)).page(id, true);
                for (int i = 0; i < 256; i++) p[i] = in.readLong();
            }
        });
    }

    private long[] pend(long day) {
        return pending.computeIfAbsent(day, d -> new long[12]);
    }

    @Override
    public void processElement(StreamRecord<Msg> r) {
        Msg m = r.getValue();
        if (m.kind == 2) {
            long[] d = pend(m.day);
            for (int i = 0; i < 4; i++) d[i] += m.v[i];
            return;
        }
        if (m.kind >= 4) {
            int side = m.kind - 4;
            long[] d = null;
            for (long x : m.v) {
                int nb = add(side, m.day, x >>> 4, (int) (x & 15));
                if (nb != 0) {
                    if (d == null) d = pend(m.day);
                    int base = 4 + side * 4;
                    for (int i = 0; i < 4; i++) {
                        if ((nb & (1 << i)) != 0) d[base + i]++;
                    }
                }
            }
            return;
        }
        int nb = add(m.kind, m.day, m.id, m.mask);
        if (nb == 0) return;
        long[] d = pend(m.day);
        int base = 4 + m.kind * 4;
        for (int i = 0; i < 4; i++) {
            if ((nb & (1 << i)) != 0) d[base + i]++;
        }
    }

    private transient long lastSlotKey = Long.MIN_VALUE;
    private transient Slot lastSlot;

    private Slot slotCached(long day, int side, int bucket) {
        long k = day * 128 + side * 64 + bucket;
        if (k != lastSlotKey || lastSlot == null) {
            lastSlot = slot(day, side, bucket);
            lastSlotKey = k;
        }
        return lastSlot;
    }

    /** ORs mask into (side, day, id); returns the bits newly set. */
    private int add(int side, long day, long id, int mask) {
        long pageNo = Msg.page(id);
        int old, now;
        if (pageNo >= 0) {
            long[] p = slotCached(day, side, (int) (pageNo & 63)).page(pageNo, true);
            int x = (int) ((id - Msg.DENSE_BASE) & 4095);
            int w = x >>> 4, sh = (x & 15) << 2;
            old = (int) ((p[w] >>> sh) & 15);
            now = old | mask;
            if (now == old) return 0;
            p[w] |= ((long) now) << sh;
            st.changed((long) side << 40 | day, pageNo);
        } else {
            Slot s = slot(day, side, Msg.bucket(id));
            if (s.fb == null) s.fb = new HashMap<>();
            Byte b = s.fb.get(id);
            old = b == null ? 0 : b;
            now = old | mask;
            if (now == old) return 0;
            s.fb.put(id, (byte) now);
            st.changed((long) side << 40 | FB | day, id);
        }
        return now & ~old;
    }

    private void flush() {
        for (Map.Entry<Long, long[]> en : pending.entrySet()) {
            output.collect(out.replace(Msg.counts(3, en.getKey(), en.getValue())));
        }
        pending.clear();
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        flush();
        long wm = mark.getTimestamp();
        List<Long> closed = null;
        for (Iterator<Map.Entry<Long, Slot>> it = slots.entrySet().iterator(); it.hasNext(); ) {
            long k = it.next().getKey();
            long day = Math.floorDiv(k, 128);
            if (Msg.dayEnd(day) <= wm) {
                it.remove();
                if (closed == null) closed = new ArrayList<>();
                if (!closed.contains(day)) closed.add(day);
            }
        }
        if (closed != null) {
            lastSlot = null;
            for (long day : closed) {
                for (long side = 0; side < 2; side++) {
                    st.dropPart(side << 40 | day);
                    st.dropPart(side << 40 | FB | day);
                }
            }
        }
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
