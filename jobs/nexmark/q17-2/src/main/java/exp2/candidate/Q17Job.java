// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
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
import java.util.HashMap;
import java.util.Map;

/**
 * Nexmark q17 (auction statistics per day), see q17.sql.
 *
 * <p>Plan: a pre-aggregator chained to the source keeps only bids, projects them to (auction, day, price) and
 * combines bids of a key in a small direct-mapped cache (Stage-3 summary, commutative merge), flushed on a
 * watermark that closes a buffered day, before every checkpoint barrier and at end of input (no state). After keyBy(auction >> 6) (blocks of 64 dense ids), the
 * aggregator keeps per day the dense block layout of Stage 4 (paged primitive columns) on the heap, checkpointed
 * through OwnedState (part = epochDay, id = auction). Changed rows are emitted before every barrier and when their
 * day closes. A day closes when the watermark reaches its last millisecond: its rows are final, the table is freed
 * and the part dropped. Guard bid_disorder: a bid of a closed day stops the job.
 */
public final class Q17Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "day", "total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "min_price",
            "max_price", "avg_price", "sum_price"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), new BigIntType(), new BigIntType(), new BigIntType(),
            new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType()});

    static final long DAY_MS = 86_400_000L;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<Partial> partials = Plumbing.events(env, a)
            .transform("preagg", new PartialType(), new PreAgg());

        DataStream<RowData> rows = partials
            .keyBy(p -> p.auction >> 6, Types.LONG)
            .transform("stats", InternalTypeInfo.of(OUT), new Stats());

        Plumbing.sink(rows, OUT, new String[] {"auction", "day"}, a);
        env.execute(a.get("job-name"));
    }

    /** Partial summary of one (auction, day): counts, null-price count, min, max, sum. */
    public static final class Partial {
        public long auction;
        public int day;
        public long n, nNull, r1, r2, min, max, sum;

        public Partial() {}
    }

    /** Stateless pre-aggregation before the shuffle (flushed on watermark, barrier and end of input). */
    static final class PreAgg extends AbstractStreamOperator<Partial>
        implements OneInputStreamOperator<RowData, Partial>, BoundedOneInput {
        private static final int SIZE = 1 << 12;
        private transient Partial[] slots;
        private transient StreamRecord<Partial> out;
        /** Smallest day among the buffered partials (Integer.MAX_VALUE: none). */
        private transient int minDay;

        @Override
        public void open() throws Exception {
            super.open();
            slots = new Partial[SIZE];
            out = new StreamRecord<>(null);
            minDay = Integer.MAX_VALUE;
        }

        @Override
        public void processElement(StreamRecord<RowData> r) {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long auction = b.getLong(Plumbing.B_AUCTION);
            int day = (int) Math.floorDiv(b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond(), DAY_MS);
            int h = (int) ((auction * 0x9E3779B97F4A7C15L + day) >>> 52) & (SIZE - 1);
            Partial p = slots[h];
            if (p != null && (p.auction != auction || p.day != day)) {
                emit(p);
                p = null;
            }
            if (p == null) {
                p = new Partial();
                p.auction = auction;
                p.day = day;
                p.min = Long.MAX_VALUE;
                p.max = Long.MIN_VALUE;
                slots[h] = p;
                if (day < minDay) {
                    minDay = day;
                }
            }
            p.n++;
            if (b.isNullAt(Plumbing.B_PRICE)) {
                p.nNull++;
            } else {
                long price = b.getLong(Plumbing.B_PRICE);
                if (price < 10_000) {
                    p.r1++;
                } else if (price < 1_000_000) {
                    p.r2++;
                }
                if (price < p.min) {
                    p.min = price;
                }
                if (price > p.max) {
                    p.max = price;
                }
                p.sum += price;
            }
        }

        private void emit(Partial p) {
            output.collect(out.replace(p));
        }

        private void flush() {
            for (int i = 0; i < SIZE; i++) {
                if (slots[i] != null) {
                    emit(slots[i]);
                    slots[i] = null;
                }
            }
            minDay = Integer.MAX_VALUE;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            // A buffered partial may follow a watermark downstream unless that watermark closes its day (the
            // aggregator's guard and day close need every on-time partial of a day before the day's closing watermark).
            if (minDay != Integer.MAX_VALUE && (minDay + 1L) * DAY_MS - 1 <= mark.getTimestamp()) {
                flush();
            }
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

    /**
     * One day's summaries in the Stage-4 dense layout: auction ids are dense, and the operator is keyed by
     * auction >> 6, so a subtask owns whole blocks of 64 consecutive ids. Each block gets a chunk of 64 slots in paged
     * primitive columns (no key stored; n == 0 is an empty slot), found through an open-addressing map block -> chunk.
     * Correct for any id (sparse ids only waste slots). Per chunk a 64-bit mask of rows changed since the last emission.
     */
    static final class Table {
        static final int PAGE_SHIFT = 16, PAGE = 1 << PAGE_SHIFT, PMASK = PAGE - 1;
        // block -> chunk + 1 (0 = absent)
        long[] bkeys = new long[1 << 12];
        int[] bvals = new int[1 << 12];
        int bsize;
        long[] chunkBlock = new long[1 << 10];
        int chunks;
        int[][] n = new int[0][], nNull = new int[0][], r1 = new int[0][], r2 = new int[0][];
        long[][] min = new long[0][], max = new long[0][], sum = new long[0][];
        long[] dirtyMask = new long[1 << 10];
        int[] dirtyList = new int[1 << 10];
        int dirtyCount;
        long lastBlock = Long.MIN_VALUE;
        int lastChunk;

        static int hash(long k) {
            long h = k * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        /** Chunk of block b, or -1. */
        int findChunk(long b) {
            if (b == lastBlock) {
                return lastChunk;
            }
            int m = bkeys.length - 1;
            int i = hash(b) & m;
            while (bvals[i] != 0) {
                if (bkeys[i] == b) {
                    lastBlock = b;
                    lastChunk = bvals[i] - 1;
                    return lastChunk;
                }
                i = (i + 1) & m;
            }
            return -1;
        }

        /** Global slot of an existing id, or -1. */
        int find(long id) {
            int c = findChunk(id >> 6);
            if (c < 0) {
                return -1;
            }
            int s = (c << 6) | (int) (id & 63);
            return n[s >>> PAGE_SHIFT][s & PMASK] == 0 ? -1 : s;
        }

        /** Global slot of id, its chunk created if absent. */
        int slot(long id) {
            long b = id >> 6;
            int c = findChunk(b);
            if (c < 0) {
                c = addChunk(b);
            }
            return (c << 6) | (int) (id & 63);
        }

        private int addChunk(long b) {
            if ((bsize + 1) * 2 > bkeys.length) {
                long[] ok = bkeys;
                int[] ov = bvals;
                bkeys = new long[ok.length * 2];
                bvals = new int[ok.length * 2];
                int m = bkeys.length - 1;
                for (int j = 0; j < ok.length; j++) {
                    if (ov[j] != 0) {
                        int i = hash(ok[j]) & m;
                        while (bvals[i] != 0) {
                            i = (i + 1) & m;
                        }
                        bkeys[i] = ok[j];
                        bvals[i] = ov[j];
                    }
                }
            }
            int c = chunks++;
            if (c == chunkBlock.length) {
                chunkBlock = java.util.Arrays.copyOf(chunkBlock, c * 2);
                dirtyMask = java.util.Arrays.copyOf(dirtyMask, c * 2);
            }
            chunkBlock[c] = b;
            int page = (c << 6) >>> PAGE_SHIFT;
            if (page == n.length) {
                n = java.util.Arrays.copyOf(n, page + 1);
                nNull = java.util.Arrays.copyOf(nNull, page + 1);
                r1 = java.util.Arrays.copyOf(r1, page + 1);
                r2 = java.util.Arrays.copyOf(r2, page + 1);
                min = java.util.Arrays.copyOf(min, page + 1);
                max = java.util.Arrays.copyOf(max, page + 1);
                sum = java.util.Arrays.copyOf(sum, page + 1);
                n[page] = new int[PAGE];
                nNull[page] = new int[PAGE];
                r1[page] = new int[PAGE];
                r2[page] = new int[PAGE];
                min[page] = new long[PAGE];
                max[page] = new long[PAGE];
                sum[page] = new long[PAGE];
            }
            int m = bkeys.length - 1;
            int i = hash(b) & m;
            while (bvals[i] != 0) {
                i = (i + 1) & m;
            }
            bkeys[i] = b;
            bvals[i] = c + 1;
            bsize++;
            lastBlock = b;
            lastChunk = c;
            return c;
        }

        void markDirty(int s) {
            int c = s >>> 6;
            long bit = 1L << (s & 63);
            long m = dirtyMask[c];
            if (m == 0) {
                if (dirtyCount == dirtyList.length) {
                    dirtyList = java.util.Arrays.copyOf(dirtyList, dirtyCount * 2);
                }
                dirtyList[dirtyCount++] = c;
            }
            dirtyMask[c] = m | bit;
        }
    }

    static void writeVar(DataOutputView out, long v) throws IOException {
        while ((v & ~0x7FL) != 0) {
            out.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.writeByte((int) v);
    }

    static long readVar(DataInputView in) throws IOException {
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

    /** Keyed by auction >> 6; per-day tables on the heap, checkpointed through OwnedState. */
    static final class Stats extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Partial, RowData>, BoundedOneInput {
        private transient HashMap<Integer, Table> days;
        private transient HashMap<Integer, StringData> dayNames;
        private transient OwnedState st;
        private transient long wm;
        private transient int lastDay;
        private transient Table lastTable;
        private transient StreamRecord<RowData> outRec;

        private Table table(int day) {
            if (lastTable != null && lastDay == day) {
                return lastTable;
            }
            Table t = days.get(day);
            if (t == null) {
                t = new Table();
                days.put(day, t);
            }
            lastDay = day;
            lastTable = t;
            return t;
        }

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            days = new HashMap<>();
            dayNames = new HashMap<>();
            wm = Long.MIN_VALUE;
            outRec = new StreamRecord<>(null);
            st = OwnedState.create(this, "acc", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    Table t = days.get((int) part);
                    int s = t == null ? -1 : t.find(id);
                    if (s < 0) {
                        return false;
                    }
                    int p = s >>> Table.PAGE_SHIFT, i = s & Table.PMASK;
                    writeVar(out, t.n[p][i]);
                    writeVar(out, t.nNull[p][i]);
                    writeVar(out, t.r1[p][i]);
                    writeVar(out, t.r2[p][i]);
                    long mn = t.min[p][i];
                    writeVar(out, zig(mn));
                    writeVar(out, zig(t.max[p][i] - mn));
                    writeVar(out, zig(t.sum[p][i]));
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    Table t = table((int) part);
                    int s = t.slot(id);
                    int p = s >>> Table.PAGE_SHIFT, i = s & Table.PMASK;
                    t.n[p][i] = (int) readVar(in);
                    t.nNull[p][i] = (int) readVar(in);
                    t.r1[p][i] = (int) readVar(in);
                    t.r2[p][i] = (int) readVar(in);
                    long mn = unzig(readVar(in));
                    t.min[p][i] = mn;
                    t.max[p][i] = mn + unzig(readVar(in));
                    t.sum[p][i] = unzig(readVar(in));
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Partial> r) {
            Partial p = r.getValue();
            if ((p.day + 1L) * DAY_MS - 1 <= wm) {
                throw new IllegalStateException("guard: bid_disorder: bid of auction " + p.auction + " on day "
                    + LocalDate.ofEpochDay(p.day) + " arrived after the watermark " + wm + " closed that day");
            }
            Table t = table(p.day);
            int s = t.slot(p.auction);
            int pg = s >>> Table.PAGE_SHIFT, i = s & Table.PMASK;
            int[] na = t.n[pg];
            if (na[i] == 0) {
                t.min[pg][i] = Long.MAX_VALUE;
                t.max[pg][i] = Long.MIN_VALUE;
            }
            na[i] = Math.addExact(na[i], Math.toIntExact(p.n));
            t.nNull[pg][i] += (int) p.nNull;
            t.r1[pg][i] += (int) p.r1;
            t.r2[pg][i] += (int) p.r2;
            if (p.min < t.min[pg][i]) {
                t.min[pg][i] = p.min;
            }
            if (p.max > t.max[pg][i]) {
                t.max[pg][i] = p.max;
            }
            t.sum[pg][i] += p.sum;
            t.markDirty(s);
            st.changed(p.day, p.auction);
        }

        private StringData dayName(int day) {
            StringData s = dayNames.get(day);
            if (s == null) {
                s = StringData.fromString(LocalDate.ofEpochDay(day).toString());
                dayNames.put(day, s);
            }
            return s;
        }

        private void emitDirty(int day, Table t) {
            StringData dn = dayName(day);
            for (int k = 0; k < t.dirtyCount; k++) {
                int c = t.dirtyList[k];
                long mask = t.dirtyMask[c];
                t.dirtyMask[c] = 0;
                long base = t.chunkBlock[c] << 6;
                while (mask != 0) {
                    int j = Long.numberOfTrailingZeros(mask);
                    mask &= mask - 1;
                    int s = (c << 6) | j;
                    int pg = s >>> Table.PAGE_SHIFT, i = s & Table.PMASK;
                    long n = t.n[pg][i];
                    long np = n - t.nNull[pg][i];
                    long r1 = t.r1[pg][i], r2 = t.r2[pg][i];
                    GenericRowData row;
                    if (np == 0) {
                        row = GenericRowData.of(base | j, dn, n, r1, r2, np - r1 - r2, null, null, null, null);
                    } else {
                        long sm = t.sum[pg][i];
                        row = GenericRowData.of(base | j, dn, n, r1, r2, np - r1 - r2, t.min[pg][i], t.max[pg][i],
                            sm / np, sm);
                    }
                    output.collect(outRec.replace(row));
                }
            }
            t.dirtyCount = 0;
        }

        private void emitAll() {
            for (Map.Entry<Integer, Table> e : days.entrySet()) {
                emitDirty(e.getKey(), e.getValue());
            }
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            wm = Math.max(wm, mark.getTimestamp());
            ArrayList<Integer> closed = null;
            for (Map.Entry<Integer, Table> e : days.entrySet()) {
                if ((e.getKey() + 1L) * DAY_MS - 1 <= wm) {
                    emitDirty(e.getKey(), e.getValue());
                    if (closed == null) {
                        closed = new ArrayList<>();
                    }
                    closed.add(e.getKey());
                }
            }
            if (closed != null) {
                for (int d : closed) {
                    days.remove(d);
                    st.dropPart(d);
                }
                lastTable = null;
            }
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            emitAll();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void endInput() {
            emitAll();
        }
    }
}
