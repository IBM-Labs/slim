// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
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
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.util.Map;

/**
 * Nexmark q4 (average closing price per category), see q4.sql and stages 1-4.
 *
 * <ol>
 *   <li>{@link Project}, chained to the source: drops persons and projects auctions and bids to {@link Ev}
 *       (a few primitive fields).
 *   <li>{@link MaxPerAuction}, keyed by auction id: the fused join + max_per_auction summary on the heap
 *       (live auctions, bids pending their auction, the seen-id bitmap), checkpointed through {@link OwnedState}.
 *       Live auctions retire when the watermark reaches {@code expires}, pending bids when it reaches their time.
 *       Emits (category, previously emitted max or NONE, new max), coalesced per auction until the next barrier.
 *       Guards: {@code unique_auction} (seen bitmap) and {@code bounded_disorder} (operator watermark).
 *   <li>{@link AvgPerCategory}, keyed by category: (sum, count), upserts (category, sum / count) before every
 *       barrier and at end of input.
 * </ol>
 */
public final class Q4Job {
    static final RowType OUT = Plumbing.row(new String[] {"category", "final"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    static final TypeInformation<Tuple3<Long, Long, Long>> CHANGE = Types.TUPLE(Types.LONG, Types.LONG, Types.LONG);

    /** "No maximum yet" (Flink tuples cannot hold null fields). */
    static final long NONE = Long.MIN_VALUE;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<Ev> events = Plumbing.events(env, a)
            .flatMap(new Project())
            .returns(Ev.class)
            .name("project-auctions-and-bids");

        DataStream<Tuple3<Long, Long, Long>> changes = events
            .keyBy(e -> e.id, Types.LONG)
            .transform("max-per-auction", CHANGE, new MaxPerAuction());

        DataStream<RowData> rows = changes
            .keyBy(t -> t.f0, Types.LONG)
            .transform("avg-per-category", InternalTypeInfo.of(OUT), new AvgPerCategory());

        Plumbing.sink(rows, OUT, new String[] {"category"}, a);
        env.execute(a.get("job-name"));
    }

    /** A projected auction (a = category, b = expires) or bid (a = price); t = its dateTime. */
    public static final class Ev {
        public boolean auction;
        public long id, t, a, b;

        public Ev() {}
    }

    /**
     * Drops persons and projects to {@link Ev}, reusing one object. Stateless: every auction and bid goes on to the
     * keyed operator, whose guards see it before anything acts on it.
     */
    static final class Project implements FlatMapFunction<RowData, Ev> {
        private transient Ev ev;

        @Override
        public void flatMap(RowData e, Collector<Ev> out) {
            if (ev == null) {
                ev = new Ev();
            }
            int type = e.getInt(Plumbing.EVENT_TYPE);
            if (type == Plumbing.AUCTION) {
                RowData r = e.getRow(Plumbing.AUCTION_ROW, 10);
                ev.auction = true;
                ev.id = r.getLong(Plumbing.A_ID);
                ev.t = r.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                ev.a = r.getLong(Plumbing.A_CATEGORY);
                ev.b = r.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond();
                out.collect(ev);
            } else if (type == Plumbing.BID) {
                RowData r = e.getRow(Plumbing.BID_ROW, 7);
                ev.auction = false;
                ev.id = r.getLong(Plumbing.B_AUCTION);
                ev.t = r.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
                ev.a = r.getLong(Plumbing.B_PRICE);
                ev.b = 0;
                out.collect(ev);
            }
        }
    }

    /**
     * Keyed by auction id. OwnedState parts: 0 live auction {dateTime, expires, max, category}; 1 pending bids
     * {(dateTime, price)...}; 2 seen-id bitmap page (id >> 12), written per key group as the page's ids of that key
     * group; 3 the watermark the key group had seen (id 0), so the guards stay armed right after a restore.
     */
    static final class MaxPerAuction extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
        implements OneInputStreamOperator<Ev, Tuple3<Long, Long, Long>>, BoundedOneInput {
        // live auction struct indices
        private static final int DT = 0, EXP = 1, MAX = 2, CAT = 3, EMITTED = 4, DIRTY = 5;
        private static final int PAGE_SHIFT = 12, PAGE_WORDS = 1 << (PAGE_SHIFT - 6);

        private transient LongMap<long[]> live;
        /** Pending bids of an auction not seen yet: [n, maxT, t0, p0, t1, p1, ...]. */
        private transient LongMap<long[]> pending;
        private transient LongMap<long[]> seen;
        /** Per seen page: the key group of each set id (so a page's entry is written without hashing). */
        private transient LongMap<byte[]> seenKg;
        private transient LongHeap expiries, pendingTimes;
        private transient long[] dirty;
        private transient int dirtyN;
        private transient long wm;
        private transient long[] kgWm;
        private transient int start, numKg;
        private transient OwnedState st;
        private transient Tuple3<Long, Long, Long> outT;
        private transient StreamRecord<Tuple3<Long, Long, Long>> outR;
        private transient int[] scratch;

        @Override
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            KeyGroupRange range = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            start = range.getStartKeyGroup();
            numKg = range.getNumberOfKeyGroups();
            live = new LongMap<>(1 << 14);
            pending = new LongMap<>(1 << 12);
            seen = new LongMap<>(1 << 12);
            seenKg = new LongMap<>(1 << 12);
            expiries = new LongHeap();
            pendingTimes = new LongHeap();
            dirty = new long[1024];
            wm = Long.MIN_VALUE;
            kgWm = new long[numKg];
            java.util.Arrays.fill(kgWm, Long.MIN_VALUE);
            scratch = new int[1 << PAGE_SHIFT];
            outT = new Tuple3<>(0L, 0L, 0L);
            outR = new StreamRecord<>(outT);
            st = OwnedState.create(this, "q4", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == 0) {
                        long[] a = live.get(id);
                        if (a == null) {
                            return false;
                        }
                        out.writeLong(a[DT]);
                        out.writeLong(a[EXP]);
                        out.writeLong(a[MAX]);
                        out.writeLong(a[CAT]);
                        return true;
                    } else if (part == 1) {
                        long[] p = pending.get(id);
                        if (p == null) {
                            return false;
                        }
                        int n = (int) p[0];
                        out.writeInt(n);
                        for (int i = 0; i < 2 * n; i++) {
                            out.writeLong(p[2 + i]);
                        }
                        return true;
                    } else if (part == 2) {
                        long[] page = seen.get(id);
                        if (page == null) {
                            return false;
                        }
                        int n = 0;
                        byte[] kgs = seenKg.get(id);
                        byte k = (byte) kg;
                        for (int w = 0; w < PAGE_WORDS; w++) {
                            long bits = page[w];
                            while (bits != 0) {
                                int b = (w << 6) + Long.numberOfTrailingZeros(bits);
                                bits &= bits - 1;
                                if (kgs[b] == k) {
                                    scratch[n++] = b;
                                }
                            }
                        }
                        if (n == 0) {
                            return false;
                        }
                        out.writeShort(n);
                        for (int i = 0; i < n; i++) {
                            out.writeShort(scratch[i]);
                        }
                        return true;
                    } else {
                        out.writeLong(Math.max(wm, kgWm[kg - start]));
                        return true;
                    }
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == 0) {
                        long[] a = new long[6];
                        a[DT] = in.readLong();
                        a[EXP] = in.readLong();
                        a[MAX] = in.readLong();
                        a[CAT] = in.readLong();
                        a[EMITTED] = a[MAX];
                        live.put(id, a);
                        expiries.push(a[EXP], id);
                    } else if (part == 1) {
                        int n = in.readInt();
                        long[] p = new long[2 + 2 * Math.max(n, 2)];
                        p[0] = n;
                        p[1] = Long.MIN_VALUE;
                        for (int i = 0; i < n; i++) {
                            p[2 + 2 * i] = in.readLong();
                            p[3 + 2 * i] = in.readLong();
                            p[1] = Math.max(p[1], p[2 + 2 * i]);
                        }
                        pending.put(id, p);
                        pendingTimes.push(p[1], id);
                    } else if (part == 2) {
                        long[] page = seen.get(id);
                        byte[] kgs = seenKg.get(id);
                        if (page == null) {
                            page = new long[PAGE_WORDS];
                            seen.put(id, page);
                            kgs = new byte[1 << PAGE_SHIFT];
                            seenKg.put(id, kgs);
                        }
                        int n = in.readShort() & 0xFFFF;
                        for (int i = 0; i < n; i++) {
                            int b = in.readShort() & 0xFFFF;
                            page[b >>> 6] |= 1L << b;
                            kgs[b] = (byte) kg;
                        }
                    } else {
                        kgWm[kg - start] = Math.max(kgWm[kg - start], in.readLong());
                    }
                }
            });
        }

        private boolean isSeen(long id) {
            long[] page = seen.get(id >> PAGE_SHIFT);
            int b = (int) (id & ((1 << PAGE_SHIFT) - 1));
            return page != null && (page[b >>> 6] & (1L << b)) != 0;
        }

        private void markSeen(long id) {
            long pg = id >> PAGE_SHIFT;
            long[] page = seen.get(pg);
            byte[] kgs = seenKg.get(pg);
            if (page == null) {
                page = new long[PAGE_WORDS];
                seen.put(pg, page);
                kgs = new byte[1 << PAGE_SHIFT];
                seenKg.put(pg, kgs);
            }
            int b = (int) (id & ((1 << PAGE_SHIFT) - 1));
            page[b >>> 6] |= 1L << b;
            kgs[b] = (byte) st.currentKeyGroup();
            st.changed(2, pg);
        }

        private void markDirty(long id, long[] a) {
            if (a[DIRTY] == 0) {
                a[DIRTY] = 1;
                if (dirtyN == dirty.length) {
                    dirty = java.util.Arrays.copyOf(dirty, dirtyN * 2);
                }
                dirty[dirtyN++] = id;
            }
        }

        @Override
        public void processElement(StreamRecord<Ev> r) throws Exception {
            Ev e = r.getValue();
            long id = e.id, t = e.t;
            if (e.auction) {
                if (isSeen(id)) {
                    throw new IllegalStateException("guard: unique_auction: auction " + id + " seen twice");
                }
                long w = Math.max(wm, kgWm[st.currentKeyGroup() - start]);
                if (t <= w) {
                    throw new IllegalStateException("guard: bounded_disorder: auction " + id + " at " + t
                        + " not after the watermark " + w);
                }
                markSeen(id);
                long[] a = new long[6];
                a[DT] = t;
                a[EXP] = e.b;
                a[MAX] = NONE;
                a[CAT] = e.a;
                a[EMITTED] = NONE;
                long[] p = pending.remove(id);
                if (p != null) {
                    st.changed(1, id);
                    for (int i = 0, n = (int) p[0]; i < n; i++) {
                        long bt = p[2 + 2 * i], bp = p[3 + 2 * i];
                        if (bt >= a[DT] && bt <= a[EXP] && bp > a[MAX]) {
                            a[MAX] = bp;
                        }
                    }
                }
                live.put(id, a);
                st.changed(0, id);
                expiries.push(a[EXP], id);
                if (a[MAX] != NONE) {
                    markDirty(id, a);
                }
                return;
            }
            long[] a = live.get(id);
            if (a != null) {
                if (t >= a[DT] && t <= a[EXP] && e.a > a[MAX]) {
                    a[MAX] = e.a;
                    st.changed(0, id);
                    markDirty(id, a);
                }
                return;
            }
            if (isSeen(id)) {
                // retired: the watermark had reached its expires, so an on-time bid is outside its window
                long w = Math.max(wm, kgWm[st.currentKeyGroup() - start]);
                if (t <= w) {
                    throw new IllegalStateException("guard: bounded_disorder: bid for retired auction " + id
                        + " at " + t + " not after the watermark " + w);
                }
                return;
            }
            long[] p = pending.get(id);
            if (p == null) {
                p = new long[6];
                p[1] = Long.MIN_VALUE;
                pending.put(id, p);
            } else if (p.length < 4 + 2 * p[0]) {
                p = java.util.Arrays.copyOf(p, p.length * 2);
                pending.put(id, p);
            }
            int n = (int) p[0];
            p[2 + 2 * n] = t;
            p[3 + 2 * n] = e.a;
            p[0] = n + 1;
            if (t > p[1]) {
                p[1] = t;
            }
            st.changed(1, id);
            pendingTimes.push(t, id);
        }

        private void emit(long[] a) {
            if (a[MAX] != a[EMITTED]) {
                outT.f0 = a[CAT];
                outT.f1 = a[EMITTED];
                outT.f2 = a[MAX];
                output.collect(outR);
                a[EMITTED] = a[MAX];
            }
            a[DIRTY] = 0;
        }

        private void flush() {
            for (int i = 0; i < dirtyN; i++) {
                long[] a = live.get(dirty[i]);
                if (a != null) {
                    emit(a);
                }
            }
            dirtyN = 0;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            if (w > wm) {
                wm = w;
                while (expiries.nonEmpty() && expiries.topTime() <= w) {
                    long id = expiries.topId(), exp = expiries.topTime();
                    expiries.pop();
                    long[] a = live.get(id);
                    if (a != null && a[EXP] == exp) {
                        emit(a);
                        live.remove(id);
                        st.changedIn(KeyGroupRangeAssignment.assignToKeyGroup(id, Plumbing.MAX_PARALLELISM), 0, id);
                    }
                }
                while (pendingTimes.nonEmpty() && pendingTimes.topTime() <= w) {
                    long id = pendingTimes.topId();
                    pendingTimes.pop();
                    long[] p = pending.get(id);
                    if (p != null && p[1] <= w) {
                        pending.remove(id);
                        st.changedIn(KeyGroupRangeAssignment.assignToKeyGroup(id, Plumbing.MAX_PARALLELISM), 1, id);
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
            for (int i = 0; i < numKg; i++) {
                st.changedIn(start + i, 3, 0);
            }
            st.snapshot();
        }

        @Override
        public void endInput() {
            flush();
        }
    }

    /** Keyed by category: sum and count of per-auction maxima; part 0, id category -> (sum, count). */
    static final class AvgPerCategory extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData>, BoundedOneInput {
        private transient LongMap<long[]> sums;
        private transient long[] changed;
        private transient int changedN;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            sums = new LongMap<>(16);
            changed = new long[16];
            st = OwnedState.create(this, "avg", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    long[] sc = sums.get(id);
                    if (sc == null) {
                        return false;
                    }
                    out.writeLong(sc[0]);
                    out.writeLong(sc[1]);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    sums.put(id, new long[] {in.readLong(), in.readLong(), 0});
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) {
            Tuple3<Long, Long, Long> c = r.getValue();
            long cat = c.f0;
            long[] sc = sums.get(cat);
            if (sc == null) {
                sc = new long[3];
                sums.put(cat, sc);
            }
            if (c.f1 != NONE) {
                sc[0] -= c.f1;
            } else {
                sc[1]++;
            }
            sc[0] += c.f2;
            st.changed(0, cat);
            if (sc[2] == 0) {
                sc[2] = 1;
                if (changedN == changed.length) {
                    changed = java.util.Arrays.copyOf(changed, changedN * 2);
                }
                changed[changedN++] = cat;
            }
        }

        private void emitChanged() {
            for (int i = 0; i < changedN; i++) {
                long[] sc = sums.get(changed[i]);
                sc[2] = 0;
                output.collect(new StreamRecord<>(GenericRowData.of(changed[i], sc[0] / sc[1])));
            }
            changedN = 0;
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            emitChanged();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void snapshotState(StateSnapshotContext context) throws Exception {
            super.snapshotState(context);
            st.snapshot();
        }

        @Override
        public void endInput() {
            emitChanged();
        }
    }
}
