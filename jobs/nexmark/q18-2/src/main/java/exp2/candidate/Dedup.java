// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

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
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

import java.io.IOException;
import java.util.Arrays;

/**
 * q18's dedup, keyed by (bidder, auction): the last row by dateTime (ties: last arrival), as in Stage 3.
 * Stage 4 layout, on the heap without per-key objects: per key group an open-addressing int[] index over dense
 * primitive arrays (bidder, auction, price, dateTime, dictionary code) and a byte slab holding extra.
 * Snapshotted through OwnedState as entry (part=bidder, id=auction). Upserts are coalesced: a changed key is
 * marked dirty and emitted before the next checkpoint barrier (and at end of input).
 */
public final class Dedup extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<BidRec, RowData>, BoundedOneInput {

    private static final int DIRTY = 1 << 31;
    private static final int CHUNK_BITS = 16, CHUNK = 1 << CHUNK_BITS;

    /** Sub-tables per key group (by hash bits), so that no column array grows into a humongous G1 object. */
    private static final int SUB_BITS = 4, SUB = 1 << SUB_BITS;
    private transient Table[] tables; // index: (keyGroup - kgStart) * SUB + sub

    static int sub(long bidder, long auction) {
        return (int) ((BidRec.key(bidder, auction) * 0xC2B2AE3D27D4EB4FL) >>> (64 - SUB_BITS));
    }

    Table table(int kgi, long bidder, long auction) {
        return tables[kgi * SUB + sub(bidder, auction)];
    }

    /** Output strings per dictionary code, shared by a key group's sub-tables (derived from st.string). */
    static final class Names {
        StringData[] ch = new StringData[0], url = new StringData[0];
    }
    private transient int kgStart;
    private transient OwnedState st;
    /** Dirty entries since the last flush: key group index, entry index. */
    private transient int[] dKg, dE;
    private transient int dN;

    final class Table {
        final int kg;
        int[] slots = new int[64]; // entry index + 1, 0 = empty
        long[] b = new long[32], a = new long[32], price = new long[32], dt = new long[32];
        int[] code = new int[32];  // dictionary sequence number | DIRTY
        long[] xp = new long[32];  // extra: slab position << 16 | length
        int n;
        byte[][] chunks = new byte[4][];
        long top; // next free slab position
        final Names nm;

        Table(int kg, Names nm) {
            this.kg = kg;
            this.nm = nm;
        }

        int find(long bidder, long auction) {
            int mask = slots.length - 1;
            int i = (int) ((BidRec.key(bidder, auction) * 0xC2B2AE3D27D4EB4FL) >>> 40) & mask;
            while (true) {
                int s = slots[i];
                if (s == 0) return -1 - i;
                int e = s - 1;
                if (b[e] == bidder && a[e] == auction) return e;
                i = (i + 1) & mask;
            }
        }

        int insert(int negSlot, long bidder, long auction) {
            if (n == b.length) {
                int c = n * 2;
                b = Arrays.copyOf(b, c);
                a = Arrays.copyOf(a, c);
                price = Arrays.copyOf(price, c);
                dt = Arrays.copyOf(dt, c);
                code = Arrays.copyOf(code, c);
                xp = Arrays.copyOf(xp, c);
            }
            int e = n++;
            b[e] = bidder;
            a[e] = auction;
            xp[e] = 0;
            slots[-1 - negSlot] = e + 1;
            if (n * 2 > slots.length) rehash();
            return e;
        }

        void rehash() {
            int[] ns = new int[slots.length * 2];
            int mask = ns.length - 1;
            for (int e = 0; e < n; e++) {
                int i = (int) ((BidRec.key(b[e], a[e]) * 0xC2B2AE3D27D4EB4FL) >>> 40) & mask;
                while (ns[i] != 0) i = (i + 1) & mask;
                ns[i] = e + 1;
            }
            slots = ns;
        }

        void setExtra(int e, byte[] src, int off, int len) {
            long p = xp[e];
            int oldLen = (int) (p & 0xFFFF);
            long pos;
            if (p != 0 && len <= oldLen) {
                pos = p >>> 16;
            } else {
                if ((top & (CHUNK - 1)) + len > CHUNK) top = (top | (CHUNK - 1)) + 1;
                pos = top;
                int c = (int) (pos >>> CHUNK_BITS);
                if (c >= chunks.length) chunks = Arrays.copyOf(chunks, chunks.length * 2);
                if (chunks[c] == null) chunks[c] = new byte[CHUNK];
                top += len;
            }
            System.arraycopy(src, off, chunks[(int) (pos >>> CHUNK_BITS)], (int) (pos & (CHUNK - 1)), len);
            xp[e] = (pos << 16) | len;
        }

        StringData channel(int c) {
            if (c >= nm.ch.length || nm.ch[c] == null) fill(c);
            return nm.ch[c];
        }

        StringData url(int c) {
            if (c >= nm.url.length || nm.url[c] == null) fill(c);
            return nm.url[c];
        }

        private void fill(int c) {
            if (c >= nm.ch.length) {
                int m = Math.max(c + 1, nm.ch.length * 2 + 16);
                nm.ch = Arrays.copyOf(nm.ch, m);
                nm.url = Arrays.copyOf(nm.url, m);
            }
            String s = st.string(((long) kg << 40) | c);
            int z = s.indexOf('\u0000');
            nm.ch[c] = StringData.fromString(s.substring(0, z));
            nm.url[c] = StringData.fromString(s.substring(z + 1));
        }
    }

    /** Unsigned LEB128 varint (the value's bits, so negative longs take 10 bytes but stay exact). */
    private static void writeVar(DataOutputView out, long v) throws IOException {
        while ((v & ~0x7FL) != 0) {
            out.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.writeByte((int) v);
    }

    private static long readVar(DataInputView in) throws IOException {
        long v = 0;
        for (int sh = 0; ; sh += 7) {
            int b = in.readUnsignedByte();
            v |= (long) (b & 0x7F) << sh;
            if ((b & 0x80) == 0) return v;
        }
    }

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        org.apache.flink.runtime.state.KeyGroupRange r =
            org.apache.flink.runtime.state.KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                Plumbing.MAX_PARALLELISM, getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        kgStart = r.getStartKeyGroup();
        tables = new Table[r.getNumberOfKeyGroups() * SUB];
        for (int i = 0; i < r.getNumberOfKeyGroups(); i++) {
            Names nm = new Names();
            for (int j = 0; j < SUB; j++) tables[i * SUB + j] = new Table(kgStart + i, nm);
        }
        out = new StreamRecord<>(null);
        dKg = new int[1024];
        dE = new int[1024];
        st = OwnedState.create(this, "last", new OwnedState.Codec() {
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                Table t = table(kg - kgStart, part, id);
                int e = t.find(part, id);
                if (e < 0) return false;
                writeVar(out, t.price[e]);
                out.writeLong(t.dt[e]);
                writeVar(out, t.code[e] & ~DIRTY);
                long p = t.xp[e];
                int len = (int) (p & 0xFFFF);
                long pos = p >>> 16;
                writeVar(out, len);
                out.write(t.chunks[(int) (pos >>> CHUNK_BITS)], (int) (pos & (CHUNK - 1)), len);
                return true;
            }

            private byte[] buf = new byte[256];

            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                long price = readVar(in), dt = in.readLong();
                int code = (int) readVar(in);
                int len = (int) readVar(in);
                if (buf.length < len) buf = new byte[len];
                in.readFully(buf, 0, len);
                Table t = table(kg - kgStart, part, id);
                int e = t.find(part, id);
                if (e < 0) e = t.insert(e, part, id);
                t.price[e] = price;
                t.dt[e] = dt;
                t.code[e] = code;
                t.setExtra(e, buf, 0, len);
            }
        });
    }

    @Override
    public void processElement(StreamRecord<BidRec> rec) throws Exception {
        BidRec v = rec.getValue();
        int ti = (st.currentKeyGroup() - kgStart) * SUB + sub(v.bidder, v.auction);
        Table t = tables[ti];
        int e = t.find(v.bidder, v.auction);
        if (e < 0) {
            e = t.insert(e, v.bidder, v.auction);
        } else {
            if (v.dateTime < t.dt[e]) return;
            if ((t.code[e] & DIRTY) != 0) {
                set(t, e, v);
                t.code[e] |= DIRTY;
                st.changed(v.bidder, v.auction);
                return;
            }
        }
        set(t, e, v);
        t.code[e] |= DIRTY;
        st.changed(v.bidder, v.auction);
        if (dN == dE.length) {
            dKg = Arrays.copyOf(dKg, dN * 2);
            dE = Arrays.copyOf(dE, dN * 2);
        }
        dKg[dN] = ti;
        dE[dN] = e;
        dN++;
    }

    private void set(Table t, int e, BidRec v) {
        t.price[e] = v.price;
        t.dt[e] = v.dateTime;
        t.code[e] = (int) (st.code(v.chUrl) & ((1L << 40) - 1));
        t.setExtra(e, v.extra, 0, v.extraLen);
    }

    private transient StreamRecord<RowData> out;

    private void flush() {
        for (int k = 0; k < dN; k++) {
            Table t = tables[dKg[k]];
            int e = dE[k];
            int c = t.code[e];
            if ((c & DIRTY) == 0) continue;
            c &= ~DIRTY;
            t.code[e] = c;
            long p = t.xp[e];
            int len = (int) (p & 0xFFFF);
            long pos = p >>> 16;
            GenericRowData r = new GenericRowData(7);
            r.setField(0, t.a[e]);
            r.setField(1, t.b[e]);
            r.setField(2, t.price[e]);
            r.setField(3, t.channel(c));
            r.setField(4, t.url(c));
            r.setField(5, TimestampData.fromEpochMillis(t.dt[e]));
            r.setField(6, StringData.fromBytes(
                Arrays.copyOfRange(t.chunks[(int) (pos >>> CHUNK_BITS)], (int) (pos & (CHUNK - 1)), (int) (pos & (CHUNK - 1)) + len)));
            output.collect(out.replace(r));
        }
        dN = 0;
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        super.prepareSnapshotPreBarrier(checkpointId);
        flush();
    }

    @Override
    public void snapshotState(StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        st.snapshot();
    }

    @Override
    public void endInput() throws Exception {
        flush();
    }

    @Override
    public void finish() throws Exception {
        flush();
        super.finish();
    }
}
