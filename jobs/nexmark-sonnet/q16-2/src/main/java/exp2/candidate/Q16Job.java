// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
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
 * Nexmark q16. Stage 1: bid filter, chained to the source, which pre-aggregates per (channel, day) (counts, max
 * minute, id -> price-class masks) and flushes on a record count, on a watermark and before a checkpoint barrier.
 * Stage 2: keyed by channel, merges the partials into per-(channel, day) accumulators on the heap (Stage 3 summary,
 * Stage 4 layout), checkpointed through OwnedState; a day is evicted when the watermark passes its end.
 */
public final class Q16Job {
    private static final long DAY_MS = 86_400_000L;
    private static final int FLUSH_BIDS = 1 << 20;

    /** (channel, day, header[c0..c3, minute], bidder entries, auction entries) */
    private static TypeInformation<Tuple5<String, Integer, long[], long[], long[]>> deltaType() {
        return Types.TUPLE(Types.STRING, Types.INT, Types.PRIMITIVE_ARRAY(Types.LONG),
            Types.PRIMITIVE_ARRAY(Types.LONG), Types.PRIMITIVE_ARRAY(Types.LONG));
    }

    private static RowType outType() {
        String[] c = {"total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "total_bidders", "rank1_bidders",
            "rank2_bidders", "rank3_bidders", "total_auctions", "rank1_auctions", "rank2_auctions", "rank3_auctions"};
        String[] names = new String[15];
        LogicalType[] types = new LogicalType[15];
        names[0] = "channel"; names[1] = "day"; names[2] = "minute";
        types[0] = Plumbing.varchar(); types[1] = Plumbing.varchar(); types[2] = Plumbing.varchar();
        for (int i = 0; i < 12; i++) {
            names[3 + i] = c[i];
            types[3 + i] = new BigIntType();
        }
        return Plumbing.row(names, types);
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        RowType out = outType();

        DataStream<Tuple5<String, Integer, long[], long[], long[]>> deltas = Plumbing.events(env, a)
            .transform("preagg", deltaType(), new PreAgg());
        DataStream<RowData> rows = deltas
            .keyBy(t -> t.f0, Types.STRING)
            .transform("q16-agg", InternalTypeInfo.of(out), new Agg());
        Plumbing.sink(rows, out, new String[] {"channel", "day"}, a);
        env.execute(a.get("job-name"));
    }

    static IllegalStateException guard(String what) {
        return new IllegalStateException("guard: bounded_disorder: " + what);
    }

    // ---------------------------------------------------------------------------------------------------------

    static final class Group {
        final String channel;
        final int day;
        Group next;
        boolean touched;
        final long[] c = new long[5];
        long lb = -1, la = -1;
        int lbm, lam;
        final IdTable bidders = new IdTable();
        final IdTable auctions = new IdTable();

        Group(String channel, int day) {
            this.channel = channel;
            this.day = day;
            c[4] = -1;
        }
    }

    static final class PreAgg extends AbstractStreamOperator<Tuple5<String, Integer, long[], long[], long[]>>
        implements OneInputStreamOperator<RowData, Tuple5<String, Integer, long[], long[], long[]>>, BoundedOneInput {
        private transient HashMap<StringData, Group> groups;
        private transient ArrayList<Group> touched;
        private transient int buffered;
        private transient long wm;
        private transient long minEnd = Long.MAX_VALUE;

        @Override
        public void open() throws Exception {
            super.open();
            groups = new HashMap<>();
            touched = new ArrayList<>();
            wm = Long.MIN_VALUE;
        }

        @Override
        public void processElement(StreamRecord<RowData> r) {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long ms = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            long dayL = Math.floorDiv(ms, DAY_MS);
            if (ms <= wm) {
                throw new IllegalStateException("guard: bounded_disorder: record at " + ms + " at or behind watermark " + wm);
            }
            int day = (int) dayL;
            int minute = (int) ((ms - dayL * DAY_MS) / 60_000L);
            StringData ch = b.getString(Plumbing.B_CHANNEL);
            Group g = groups.get(ch);
            Group head = g;
            while (g != null && g.day != day) {
                g = g.next;
            }
            if (g == null) {
                g = new Group(ch.toString(), day);
                if (head == null) {
                    groups.put(StringData.fromString(g.channel), g);
                } else {
                    g.next = head.next;
                    head.next = g;
                }
            }
            if (!g.touched) {
                g.touched = true;
                touched.add(g);
                minEnd = Math.min(minEnd, (day + 1) * DAY_MS);
            }
            long[] c = g.c;
            c[0]++;
            if (minute > c[4]) {
                c[4] = minute;
            }
            int mask = 1;
            if (!b.isNullAt(Plumbing.B_PRICE)) {
                long p = b.getLong(Plumbing.B_PRICE);
                int rank = p < 10_000 ? 1 : p < 1_000_000 ? 2 : 3;
                c[rank]++;
                mask |= 1 << rank;
            }
            if (!b.isNullAt(Plumbing.B_BIDDER)) {
                long id = b.getLong(Plumbing.B_BIDDER);
                if (id != g.lb) {
                    g.lb = id;
                    g.lbm = g.bidders.or(id, mask) | mask;
                } else if ((g.lbm | mask) != g.lbm) {
                    g.lbm = g.bidders.or(id, mask) | mask;
                }
            }
            if (!b.isNullAt(Plumbing.B_AUCTION)) {
                long id = b.getLong(Plumbing.B_AUCTION);
                if (id != g.la) {
                    g.la = id;
                    g.lam = g.auctions.or(id, mask) | mask;
                } else if ((g.lam | mask) != g.lam) {
                    g.lam = g.auctions.or(id, mask) | mask;
                }
            }
            if (++buffered >= FLUSH_BIDS) {
                flush();
            }
        }

        private void flush() {
            for (int i = 0, n = touched.size(); i < n; i++) {
                Group g = touched.get(i);
                output.collect(new StreamRecord<>(Tuple5.of(g.channel, g.day, g.c.clone(), g.bidders.entries(),
                    g.auctions.entries())));
                java.util.Arrays.fill(g.c, 0, 4, 0L);
                g.c[4] = -1;
                g.bidders.clear();
                g.auctions.clear();
                g.touched = false;
                g.lb = -1;
                g.la = -1;
            }
            touched.clear();
            buffered = 0;
            minEnd = Long.MAX_VALUE;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            if (mark.getTimestamp() >= minEnd) {
                flush();
            }
            wm = mark.getTimestamp();
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            flush();
        }

        @Override
        public void endInput() {
            flush();
        }

        @Override
        public void finish() throws Exception {
            flush();
            super.finish();
        }
    }

    // ---------------------------------------------------------------------------------------------------------

    static final class Acc {
        final long gid;
        boolean dirty;
        final long[] c = new long[12];
        int minute = -1;
        final IdTable bidders = new IdTable();
        final IdTable auctions = new IdTable();

        Acc(long gid) {
            this.gid = gid;
        }
    }

    static final class Agg extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple5<String, Integer, long[], long[], long[]>, RowData>, BoundedOneInput {
        private final long[] scratch = new long[IdTable.CHUNK];
        private transient OwnedState st;
        private transient int start;
        private transient HashMap<Long, Acc>[] accs;
        private transient ArrayList<Acc> dirty;
        private transient long minDayEnd;

        @Override
        @SuppressWarnings("unchecked")
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            var ti = getRuntimeContext().getTaskInfo();
            KeyGroupRange kgr = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                Plumbing.MAX_PARALLELISM, ti.getNumberOfParallelSubtasks(), ti.getIndexOfThisSubtask());
            start = kgr.getStartKeyGroup();
            int n = kgr.getNumberOfKeyGroups();
            accs = new HashMap[Math.max(n, 0)];
            for (int i = 0; i < accs.length; i++) {
                accs[i] = new HashMap<>();
            }
            dirty = new ArrayList<>();
            minDayEnd = Long.MAX_VALUE;
            st = OwnedState.create(this, "q16", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    Acc a = accs[kg - start].get(part);
                    if (a == null) {
                        return false;
                    }
                    if (id == -1) {
                        for (int i = 0; i < 12; i++) {
                            out.writeLong(a.c[i]);
                        }
                        out.writeInt(a.minute);
                        return true;
                    }
                    IdTable tab = (id & 1) == 0 ? a.bidders : a.auctions;
                    int from = (int) (id >> 1) * IdTable.CHUNK;
                    int cnt = Math.min(tab.logN - from, IdTable.CHUNK);
                    if (cnt <= 0) {
                        return false;
                    }
                    out.writeByte(cnt);
                    long[] sc = scratch;
                    System.arraycopy(tab.log, from, sc, 0, cnt);
                    java.util.Arrays.sort(sc, 0, cnt);
                    long prev = 0;
                    for (int i = 0; i < cnt; i++) {
                        long d = sc[i] - prev;
                        prev = sc[i];
                        while ((d & ~0x7fL) != 0) {
                            out.writeByte((int) ((d & 0x7f) | 0x80));
                            d >>>= 7;
                        }
                        out.writeByte((int) d);
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    Acc a = accs[kg - start].computeIfAbsent(part, Acc::new);
                    minDayEnd = Math.min(minDayEnd, ((part & 0xffff) + 1) * DAY_MS);
                    if (id == -1) {
                        for (int i = 0; i < 12; i++) {
                            a.c[i] = in.readLong();
                        }
                        a.minute = in.readInt();
                    } else {
                        int cnt = in.readByte();
                        long[] es = new long[cnt];
                        long prev = 0;
                        for (int i = 0; i < cnt; i++) {
                            long d = 0;
                            int sh = 0;
                            int b;
                            while (((b = in.readByte()) & 0x80) != 0) {
                                d |= (long) (b & 0x7f) << sh;
                                sh += 7;
                            }
                            d |= (long) b << sh;
                            prev += d;
                            es[i] = prev;
                        }
                        ((id & 1) == 0 ? a.bidders : a.auctions).restoreChunk((int) (id >> 1), es, cnt);
                    }
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Tuple5<String, Integer, long[], long[], long[]>> r) {
            Tuple5<String, Integer, long[], long[], long[]> d = r.getValue();
            int day = d.f1;
            long dayEnd = (day + 1) * DAY_MS;
            if (dayEnd <= currentWatermark) {
                throw new IllegalStateException("guard: bounded_disorder: record of day " + day + " at watermark " + currentWatermark);
            }
            long gid = (st.code(d.f0) << 16) | day;
            HashMap<Long, Acc> m = accs[st.currentKeyGroup() - start];
            Acc a = m.get(gid);
            if (a == null) {
                a = new Acc(gid);
                m.put(gid, a);
                if (dayEnd < minDayEnd) {
                    minDayEnd = dayEnd;
                }
            }
            if (!a.dirty) {
                a.dirty = true;
                dirty.add(a);
            }
            long[] h = d.f2;
            long[] c = a.c;
            for (int i = 0; i < 4; i++) {
                c[i] += h[i];
            }
            if (h[4] > a.minute) {
                a.minute = (int) h[4];
            }
            st.changed(gid, -1);
            merge(a, d.f3, a.bidders, 4, gid, 0);
            merge(a, d.f4, a.auctions, 8, gid, 1);
        }

        private void merge(Acc a, long[] es, IdTable tab, int base, long gid, int kind) {
            long[] c = a.c;
            int before = tab.logN;
            for (long e : es) {
                long id = e >>> 4;
                int mask = (int) (e & 15);
                int old = tab.or(id, mask);
                int fresh = mask & ~old;
                if (fresh != 0) {
                    for (int bit = 0; bit < 4; bit++) {
                        c[base + bit] += (fresh >> bit) & 1;
                    }
                    tab.append((id << 4) | fresh);
                }
            }
            if (tab.logN > before) {
                for (int ch = before / IdTable.CHUNK, last = (tab.logN - 1) / IdTable.CHUNK; ch <= last; ch++) {
                    st.changed(gid, ((long) ch << 1) | kind);
                }
            }
        }

        private long currentWatermark = Long.MIN_VALUE;

        private void emitDirty() {
            for (int i = 0, n = dirty.size(); i < n; i++) {
                Acc a = dirty.get(i);
                a.dirty = false;
                Object[] f = new Object[15];
                f[0] = StringData.fromString(st.string(a.gid >>> 16));
                f[1] = StringData.fromString(LocalDate.ofEpochDay(a.gid & 0xffff).toString());
                int m = a.minute;
                f[2] = StringData.fromString(String.valueOf((char) ('0' + m / 600)) + (char) ('0' + m / 60 % 10) + ':'
                    + (char) ('0' + m % 60 / 10) + (char) ('0' + m % 10));
                for (int k = 0; k < 12; k++) {
                    f[3 + k] = a.c[k];
                }
                output.collect(new StreamRecord<>(GenericRowData.of(f)));
            }
            dirty.clear();
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            currentWatermark = w;
            if (w >= minDayEnd) {
                emitDirty();
                long next = Long.MAX_VALUE;
                for (int i = 0; i < accs.length; i++) {
                    var it = accs[i].values().iterator();
                    while (it.hasNext()) {
                        Acc a = it.next();
                        long end = ((a.gid & 0xffff) + 1) * DAY_MS;
                        if (end <= w) {
                            it.remove();
                            st.dropPartIn(start + i, a.gid);
                        } else if (end < next) {
                            next = end;
                        }
                    }
                }
                minDayEnd = next;
            }
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            emitDirty();
        }

        @Override
        public void endInput() {
            emitDirty();
        }

        @Override
        public void finish() throws Exception {
            emitDirty();
            super.finish();
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }
}
