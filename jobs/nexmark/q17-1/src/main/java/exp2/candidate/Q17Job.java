// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Map;

/**
 * Nexmark q17 (auction statistics per day), see q17.sql.
 *
 * <p>Pipeline: source -> {@link Combine} (chained: keeps bids only, pre-aggregates the Stage-3 summary per
 * (auction, day) in a small direct-mapped cache, flushed on collision, watermark, barrier and end of input) ->
 * keyBy(auction) -> {@link Agg} (heap open-addressing table per key group and open day, snapshotted through
 * {@link OwnedState} as entries (part = epoch day, id = auction)).
 *
 * <p>Retirement and guard (invariant {@code bd}, bounded_disorder): when the operator watermark reaches the last
 * millisecond of a day, the day's rows are emitted and its tables dropped. A summary of a closed day arriving later
 * throws {@code guard: bd}. The first open day is checkpointed (meta entry in every key group).
 *
 * <p>Partial summary layout (long[]): auction, day, n, r1, r2, nulls, min, max, sum.
 */
public final class Q17Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "day", "total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "min_price",
            "max_price", "avg_price", "sum_price"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), new BigIntType(), new BigIntType(), new BigIntType(),
            new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType()});

    static final long DAY_MS = 86_400_000L;
    static final int P_AUCTION = 0, P_DAY = 1, P_N = 2, P_R1 = 3, P_R2 = 4, P_NUL = 5, P_MIN = 6, P_MAX = 7,
        P_SUM = 8, P_LEN = 9;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<long[]> partials = Plumbing.events(env, a)
            .transform("combine", PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO, new Combine())
            .name("combine");

        DataStream<RowData> rows = partials
            .keyBy(p -> p[P_AUCTION] >> B_SHIFT, Types.LONG)
            .transform("stats", InternalTypeInfo.of(OUT), new Agg())
            .name("stats");

        Plumbing.sink(rows, OUT, new String[] {"auction", "day"}, a);
        env.execute(a.get("job-name"));
    }

    static long mix(long k) {
        k *= 0x9E3779B97F4A7C15L;
        return k ^ (k >>> 29);
    }

    /** Pre-shuffle combiner, chained to the source; holds no state across a barrier. */
    static final class Combine extends AbstractStreamOperator<long[]>
        implements OneInputStreamOperator<RowData, long[]>, BoundedOneInput {
        static final int SLOTS = 4096, MASK = SLOTS - 1;
        private transient long[] auc, day, n, r1, r2, nul, mn, mx, sum;
        private transient boolean[] used;
        private transient int[] usedList;
        private transient int usedN;
        private transient long[] outBuf;
        private transient StreamRecord<long[]> outRec;

        @Override
        public void open() throws Exception {
            super.open();
            auc = new long[SLOTS]; day = new long[SLOTS]; n = new long[SLOTS]; r1 = new long[SLOTS];
            r2 = new long[SLOTS]; nul = new long[SLOTS]; mn = new long[SLOTS]; mx = new long[SLOTS];
            sum = new long[SLOTS]; used = new boolean[SLOTS]; usedList = new int[SLOTS];
            outBuf = new long[P_LEN];
            outRec = new StreamRecord<>(outBuf);
        }

        @Override
        public void processElement(StreamRecord<RowData> r) {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long a = b.getLong(Plumbing.B_AUCTION);
            long d = Math.floorDiv(b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond(), DAY_MS);
            int i = (int) mix(a * 31 + d) & MASK;
            if (used[i]) {
                if (auc[i] != a || day[i] != d) {
                    emit(i);
                    init(i, a, d);
                }
            } else {
                used[i] = true;
                usedList[usedN++] = i;
                init(i, a, d);
            }
            n[i]++;
            if (b.isNullAt(Plumbing.B_PRICE)) {
                nul[i]++;
                return;
            }
            long p = b.getLong(Plumbing.B_PRICE);
            if (p < 10_000) {
                r1[i]++;
            } else if (p < 1_000_000) {
                r2[i]++;
            }
            if (p < mn[i]) {
                mn[i] = p;
            }
            if (p > mx[i]) {
                mx[i] = p;
            }
            sum[i] += p;
        }

        private void init(int i, long a, long d) {
            auc[i] = a; day[i] = d; n[i] = 0; r1[i] = 0; r2[i] = 0; nul[i] = 0;
            mn[i] = Long.MAX_VALUE; mx[i] = Long.MIN_VALUE; sum[i] = 0;
        }

        private void emit(int i) {
            long[] o = outBuf;
            o[P_AUCTION] = auc[i]; o[P_DAY] = day[i]; o[P_N] = n[i]; o[P_R1] = r1[i]; o[P_R2] = r2[i];
            o[P_NUL] = nul[i]; o[P_MIN] = mn[i]; o[P_MAX] = mx[i]; o[P_SUM] = sum[i];
            output.collect(outRec);
        }

        private void flush() {
            for (int k = 0; k < usedN; k++) {
                int i = usedList[k];
                emit(i);
                used[i] = false;
            }
            usedN = 0;
        }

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
        public void endInput() {
            flush();
        }
    }

    static final int B_SHIFT = 6, B_SIZE = 1 << B_SHIFT, B_MASK = B_SIZE - 1;
    /** Marks an entry whose min/max does not fit an int; the longs are in {@link Table#wide}. */
    static final int WIDE = Integer.MIN_VALUE;

    /**
     * One key group and one day: an open-addressing map block id (auction >> 6) -> block slot, and a slab of
     * dense per-auction columns, 64 entries per block. Entry present: n > 0.
     */
    static final class Table {
        final long day;
        final StringData dayStr;
        long[] bkeys;
        int[] bslot;            // slot + 1, 0 = empty
        int bmask, nblocks;
        // per block
        long[] blockId, emitMask;
        int[] ckEpoch;
        // per entry (block slot * 64 + (auction & 63))
        int[] n, r1, r2, nul, mn, mx;
        long[] sum;
        java.util.HashMap<Integer, long[]> wide;
        int[] dl;
        int dn;

        Table(long day) {
            this.day = day;
            this.dayStr = StringData.fromString(LocalDate.ofEpochDay(day).toString());
            bkeys = new long[64];
            bslot = new int[64];
            bmask = 63;
            allocSlab(16);
            dl = new int[16];
        }

        private void allocSlab(int blocks) {
            blockId = grow(blockId, blocks);
            emitMask = grow(emitMask, blocks);
            ckEpoch = grow(ckEpoch, blocks);
            int e = blocks * B_SIZE;
            n = grow(n, e); r1 = grow(r1, e); r2 = grow(r2, e); nul = grow(nul, e);
            mn = grow(mn, e); mx = grow(mx, e); sum = grow(sum, e);
        }

        static long[] grow(long[] a, int len) {
            return a == null ? new long[len] : java.util.Arrays.copyOf(a, len);
        }

        static int[] grow(int[] a, int len) {
            return a == null ? new int[len] : java.util.Arrays.copyOf(a, len);
        }

        /** Block slot of block id b, or -1. */
        int find(long b) {
            int i = (int) mix(b) & bmask;
            int s;
            while ((s = bslot[i]) != 0) {
                if (bkeys[i] == b) {
                    return s - 1;
                }
                i = (i + 1) & bmask;
            }
            return -1;
        }

        /** Block slot of block id b, created if absent. */
        int block(long b) {
            int i = (int) mix(b) & bmask;
            int s;
            while ((s = bslot[i]) != 0) {
                if (bkeys[i] == b) {
                    return s - 1;
                }
                i = (i + 1) & bmask;
            }
            if (nblocks == blockId.length) {
                allocSlab(nblocks * 2);
            }
            int slot = nblocks++;
            blockId[slot] = b;
            ckEpoch[slot] = -1;
            bkeys[i] = b;
            bslot[i] = slot + 1;
            if (nblocks * 2 > bmask) {
                rehash();
            }
            return slot;
        }

        private void rehash() {
            int cap = (bmask + 1) * 2;
            bkeys = new long[cap];
            bslot = new int[cap];
            bmask = cap - 1;
            for (int slot = 0; slot < nblocks; slot++) {
                int i = (int) mix(blockId[slot]) & bmask;
                while (bslot[i] != 0) {
                    i = (i + 1) & bmask;
                }
                bkeys[i] = blockId[slot];
                bslot[i] = slot + 1;
            }
        }

        /** Merges a partial summary into entry e (of block slot). */
        void add(int slot, int e, long pn, long pr1, long pr2, long pnul, long pmin, long pmax, long psum) {
            int had = n[e] - nul[e];
            n[e] += (int) pn;
            r1[e] += (int) pr1;
            r2[e] += (int) pr2;
            nul[e] += (int) pnul;
            if (pn - pnul > 0) {
                sum[e] += psum;
                if (had > 0 && mn[e] == WIDE) {
                    long[] w = wide.get(e);
                    w[0] = Math.min(w[0], pmin);
                    w[1] = Math.max(w[1], pmax);
                } else {
                    long cmn = had > 0 ? Math.min(mn[e], pmin) : pmin;
                    long cmx = had > 0 ? Math.max(mx[e], pmax) : pmax;
                    setMinMax(e, cmn, cmx);
                }
            }
            long bit = 1L << (e & B_MASK);
            if ((emitMask[slot] & bit) == 0) {
                if (emitMask[slot] == 0) {
                    if (dn == dl.length) {
                        dl = java.util.Arrays.copyOf(dl, dn * 2);
                    }
                    dl[dn++] = slot;
                }
                emitMask[slot] |= bit;
            }
        }

        void setMinMax(int e, long cmn, long cmx) {
            if (cmn > Integer.MIN_VALUE && cmn <= Integer.MAX_VALUE && cmx > Integer.MIN_VALUE
                && cmx <= Integer.MAX_VALUE) {
                mn[e] = (int) cmn;
                mx[e] = (int) cmx;
            } else {
                if (wide == null) {
                    wide = new java.util.HashMap<>();
                }
                mn[e] = WIDE;
                wide.put(e, new long[] {cmn, cmx});
            }
        }

        long min(int e) {
            return mn[e] == WIDE ? wide.get(e)[0] : mn[e];
        }

        long max(int e) {
            return mn[e] == WIDE ? wide.get(e)[1] : mx[e];
        }
    }

    /** Keyed by auction block (auction >> 6); per local key group, the tables of the open days. */
    static final class Agg extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<long[], RowData>, BoundedOneInput {
        static final long META = Long.MIN_VALUE;
        private transient ArrayList<Table>[] tables;
        private transient int start, numKg;
        private transient OwnedState st;
        /** Days below this are closed (retired): the bd guard boundary. */
        private transient long firstOpenDay;
        private transient StreamRecord<RowData> outRec;
        private transient long lastWm;
        /** Checkpoint epoch: a block is marked changed once per epoch. */
        private transient int epoch;
        private transient Table last;
        private transient int lastKg;

        @Override
        @SuppressWarnings("unchecked")
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            KeyGroupRange range = org.apache.flink.runtime.state.KeyGroupRangeAssignment
                .computeKeyGroupRangeForOperatorIndex(
                    getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            start = range.getStartKeyGroup();
            numKg = range.getNumberOfKeyGroups();
            tables = new ArrayList[numKg];
            for (int i = 0; i < numKg; i++) {
                tables[i] = new ArrayList<>(2);
            }
            firstOpenDay = Long.MIN_VALUE;
            lastWm = Long.MIN_VALUE;
            lastKg = -1;
            outRec = new StreamRecord<>(null);
            st = OwnedState.create(this, "acc", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == META) {
                        out.writeLong(firstOpenDay);
                        return true;
                    }
                    Table t = get(kg - start, part);
                    int slot = t == null ? -1 : t.find(id);
                    if (slot < 0) {
                        return false;
                    }
                    int base = slot * B_SIZE;
                    long mask = 0;
                    for (int j = 0; j < B_SIZE; j++) {
                        if (t.n[base + j] != 0) {
                            mask |= 1L << j;
                        }
                    }
                    out.writeLong(mask);
                    for (int j = 0; j < B_SIZE; j++) {
                        int e = base + j;
                        if (t.n[e] == 0) {
                            continue;
                        }
                        varint(out, t.n[e]);
                        varint(out, t.r1[e]);
                        varint(out, t.r2[e]);
                        varint(out, t.nul[e]);
                        if (t.n[e] > t.nul[e]) {
                            varint(out, zig(t.min(e)));
                            varint(out, zig(t.max(e)));
                            varint(out, zig(t.sum[e]));
                        }
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == META) {
                        firstOpenDay = Math.max(firstOpenDay, in.readLong());
                        return;
                    }
                    Table t = getOrCreate(kg - start, part);
                    int slot = t.block(id);
                    int base = slot * B_SIZE;
                    long mask = in.readLong();
                    for (int j = 0; j < B_SIZE; j++) {
                        if ((mask & (1L << j)) == 0) {
                            continue;
                        }
                        int e = base + j;
                        t.n[e] = (int) unvarint(in);
                        t.r1[e] = (int) unvarint(in);
                        t.r2[e] = (int) unvarint(in);
                        t.nul[e] = (int) unvarint(in);
                        if (t.n[e] > t.nul[e]) {
                            long mn = unzig(unvarint(in));
                            long mx = unzig(unvarint(in));
                            t.setMinMax(e, mn, mx);
                            t.sum[e] = unzig(unvarint(in));
                        }
                    }
                }
            });
        }

        private Table get(int lkg, long day) {
            ArrayList<Table> l = tables[lkg];
            for (int j = 0, s = l.size(); j < s; j++) {
                Table t = l.get(j);
                if (t.day == day) {
                    return t;
                }
            }
            return null;
        }

        private Table getOrCreate(int lkg, long day) {
            Table t = get(lkg, day);
            if (t == null) {
                t = new Table(day);
                tables[lkg].add(t);
            }
            return t;
        }

        @Override
        public void processElement(StreamRecord<long[]> r) {
            long[] p = r.getValue();
            long d = p[P_DAY];
            if (d < firstOpenDay) {
                throw new IllegalStateException("guard: bd: bid of auction " + p[P_AUCTION] + " for closed day "
                    + LocalDate.ofEpochDay(d) + " arrived behind the watermark " + lastWm);
            }
            long a = p[P_AUCTION];
            long b = a >> B_SHIFT;
            int kg = st.currentKeyGroup();
            Table t = last;
            if (t == null || kg != lastKg || t.day != d) {
                t = getOrCreate(kg - start, d);
                last = t;
                lastKg = kg;
            }
            int slot = t.block(b);
            t.add(slot, slot * B_SIZE + (int) (a & B_MASK), p[P_N], p[P_R1], p[P_R2], p[P_NUL], p[P_MIN],
                p[P_MAX], p[P_SUM]);
            if (t.ckEpoch[slot] != epoch) {
                t.ckEpoch[slot] = epoch;
                st.changed(d, b);
            }
        }

        private void emitDirty(Table t) {
            for (int k = 0; k < t.dn; k++) {
                int slot = t.dl[k];
                long m = t.emitMask[slot];
                t.emitMask[slot] = 0;
                while (m != 0) {
                    int j = Long.numberOfTrailingZeros(m);
                    m &= m - 1;
                    emitRow(t, slot, slot * B_SIZE + j);
                }
            }
            t.dn = 0;
        }

        private void emitRow(Table t, int slot, int e) {
            long auction = (t.blockId[slot] << B_SHIFT) | (e & B_MASK);
            long n = t.n[e];
            long m = n - t.nul[e];
            GenericRowData row;
            if (m == 0) {
                row = GenericRowData.of(auction, t.dayStr, n, 0L, 0L, 0L, null, null, null, null);
            } else {
                long r1 = t.r1[e], r2 = t.r2[e], s = t.sum[e];
                row = GenericRowData.of(auction, t.dayStr, n, r1, r2, m - r1 - r2, t.min(e), t.max(e), s / m, s);
            }
            output.collect(outRec.replace(row));
        }

        private void emitAll() {
            for (int k = 0; k < numKg; k++) {
                ArrayList<Table> l = tables[k];
                for (int j = 0; j < l.size(); j++) {
                    emitDirty(l.get(j));
                }
            }
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long wm = mark.getTimestamp();
            lastWm = wm;
            long open = wm == Long.MAX_VALUE ? Long.MAX_VALUE : Math.floorDiv(wm + 1, DAY_MS);
            if (open > firstOpenDay) {
                retireBefore(open);
            }
            super.processWatermark(mark);
        }

        /** Emits the final rows of every day below {@code open}, drops their tables and moves the guard boundary. */
        private void retireBefore(long open) {
            java.util.TreeSet<Long> days = new java.util.TreeSet<>();
            for (int k = 0; k < numKg; k++) {
                ArrayList<Table> l = tables[k];
                for (int j = l.size() - 1; j >= 0; j--) {
                    Table t = l.get(j);
                    if (t.day < open) {
                        emitDirty(t);
                        l.remove(j);
                        days.add(t.day);
                    }
                }
            }
            last = null;
            for (long d : days) {
                st.dropPart(d);
            }
            firstOpenDay = open;
            for (int k = 0; k < numKg; k++) {
                st.changedIn(start + k, META, 0);
            }
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            emitAll();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void snapshotState(StateSnapshotContext context) throws Exception {
            super.snapshotState(context);
            st.snapshot();
            epoch++;
        }

        @Override
        public void endInput() {
            emitAll();
        }
    }

    static void varint(DataOutputView out, long v) throws IOException {
        while ((v & ~0x7FL) != 0) {
            out.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.writeByte((int) v);
    }

    static long unvarint(DataInputView in) throws IOException {
        long v = 0;
        int shift = 0;
        while (true) {
            int b = in.readByte();
            v |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return v;
            }
            shift += 7;
        }
    }

    static long zig(long v) {
        return (v << 1) ^ (v >> 63);
    }

    static long unzig(long v) {
        return (v >>> 1) ^ -(v & 1);
    }
}
