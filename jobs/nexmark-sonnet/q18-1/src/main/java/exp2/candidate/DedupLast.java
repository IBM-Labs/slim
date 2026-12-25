// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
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
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;

import java.io.IOException;
import java.util.Arrays;

/**
 * Stage 3/4 summary of q18's dedup: per (bidder, auction) the row with the greatest dateTime (ties: latest arrival), in
 * one open-addressing table per subtask, checkpointed through {@link OwnedState} (entry = (bidder, auction)).
 * Rows are emitted when they change a checkpoint's worth (before each barrier) and when evicted, never in between:
 * an upsert stream needs only each key's last row. A row is evicted once the watermark has reached its dateTime
 * (every on-time record then replaces it); a late record whose key is absent stops the job (bounded_disorder).
 */
public final class DedupLast extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<RowData, RowData>, BoundedOneInput {
    private static final byte DIRTY = 1, PERSISTED = 2, OCC = 4;
    private static final long SWEEP_MS = 1000;

    private transient int cap, mask, size;
    private transient long[] bidder, auction, dt;
    private transient int[] kgs;
    private transient byte[] flags;
    private transient OwnedState st;
    private transient long wm, lastSweep;
    private transient StreamRecord<RowData> out;
    private transient RowDataSerializer ser;

    private void alloc(int c) {
        cap = c;
        mask = c - 1;
        bidder = new long[c];
        auction = new long[c];
        dt = new long[c];
        kgs = new int[c];
        flags = new byte[c];
        size = 0;
    }

    private static int hash(long bd, long au) {
        return (int) (((bd * 0x9E3779B97F4A7C15L + au) * 0xC2B2AE3D27D4EB4FL) >>> 36);
    }

    /** Slot of the key, or -(free slot)-1. */
    private int find(long bd, long au) {
        int i = hash(bd, au) & mask;
        while (flags[i] != 0) {
            if (bidder[i] == bd && auction[i] == au) {
                return i;
            }
            i = (i + 1) & mask;
        }
        return -i - 1;
    }

    private void insert(int kg, long bd, long au, long t, byte f) {
        if ((size + 1) * 2 > cap) {
            rebuild(cap * 2);
        }
        int i = find(bd, au);
        if (i >= 0) {
            throw new IllegalStateException("duplicate entry on insert");
        }
        i = -i - 1;
        bidder[i] = bd;
        auction[i] = au;
        dt[i] = t;
        kgs[i] = kg;
        flags[i] = (byte) (f | OCC);
        size++;
    }

    /** Re-hashes the live entries into a table of c slots. */
    private void rebuild(int c) {
        long[] ob = bidder, oa = auction, od = dt;
        int[] ok = kgs;
        byte[] of = flags;
        int oc = cap;
        alloc(c);
        for (int i = 0; i < oc; i++) {
            if (of[i] == 0) {
                continue;
            }
            int j = hash(ob[i], oa[i]) & mask;
            while (flags[j] != 0) {
                j = (j + 1) & mask;
            }
            bidder[j] = ob[i];
            auction[j] = oa[i];
            dt[j] = od[i];
            kgs[j] = ok[i];
            flags[j] = of[i];
            size++;
        }
    }

    /** Drops the entries whose dateTime the watermark reached (in place, backward-shift deletion). */
    private void evict(long w) {
        for (int i = 0; i < cap; i++) {
            while (flags[i] != 0 && dt[i] <= w) {
                if ((flags[i] & PERSISTED) != 0) {
                    st.changedIn(kgs[i], bidder[i], auction[i]);
                }
                removeAt(i);
                size--;
            }
        }
    }

    private void removeAt(int i) {
        int j = i;
        while (true) {
            j = (j + 1) & mask;
            if (flags[j] == 0) {
                break;
            }
            int h = hash(bidder[j], auction[j]) & mask;
            // entry j may move to i if its home h is not cyclically in (i, j]
            boolean inRange = i <= j ? (i < h && h <= j) : (i < h || h <= j);
            if (!inRange) {
                bidder[i] = bidder[j];
                auction[i] = auction[j];
                dt[i] = dt[j];
                kgs[i] = kgs[j];
                flags[i] = flags[j];
                i = j;
            }
        }
        flags[i] = 0;
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        alloc(1 << 12);
        wm = Long.MIN_VALUE;
        lastSweep = Long.MIN_VALUE;
        out = new StreamRecord<>(null);
        ser = new RowDataSerializer(Plumbing.BID_TYPE);
        st = OwnedState.create(this, "dedup", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long bd, long au, DataOutputView o) throws IOException {
                int i = find(bd, au);
                if (i < 0) {
                    return false;
                }
                o.writeLong(dt[i]);
                return true;
            }

            @Override
            public void read(int kg, long bd, long au, DataInputView in) throws IOException {
                insert(kg, bd, au, in.readLong(), PERSISTED);
            }
        });
    }

    @Override
    public void processElement(StreamRecord<RowData> record) {
        RowData r = record.getValue();
        long bd = r.getLong(Plumbing.B_BIDDER), au = r.getLong(Plumbing.B_AUCTION);
        long t = r.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        int i = find(bd, au);
        if (i >= 0) {
            if (t >= dt[i]) {
                dt[i] = t;
                flags[i] |= DIRTY;
                output.collect(record);
            }
            return;
        }
        if (t <= wm) {
            throw new IllegalStateException("guard: bounded_disorder: record of bidder " + bd + " auction " + au
                + " at event time " + t + " is at or behind the watermark " + wm + " and its key is not held (evicted?)");
        }
        insert(st.currentKeyGroup(), bd, au, t, DIRTY);
        output.collect(record);
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long w = mark.getTimestamp();
        wm = Math.max(wm, w);
        if (lastSweep == Long.MIN_VALUE || w == Long.MAX_VALUE || w >= lastSweep + SWEEP_MS) {
            lastSweep = w;
            evict(w);
            int c = cap;
            while (c > (1 << 12) && size * 8 < c) {
                c >>= 1;
            }
            if (c != cap) {
                rebuild(c);
            }
        }
        super.processWatermark(mark);
    }

    private void flushDirty() {
        for (int i = 0; i < cap; i++) {
            if ((flags[i] & DIRTY) != 0) {
                st.changedIn(kgs[i], bidder[i], auction[i]);
                flags[i] = PERSISTED | OCC;
            }
        }
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flushDirty();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }

    @Override
    public void endInput() {
        flushDirty();
    }
}
