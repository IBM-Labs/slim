// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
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
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.PriorityQueue;

/**
 * Nexmark q4 (average closing price per category), see q4.sql, as designed in stages 1-4.
 * <ol>
 *   <li>A pre-filter chained to the source drops persons and projects auctions and bids to the
 *       primitive fields the summaries keep ({@link Ev}).
 *   <li>{@link JoinMax}, keyed by auction id: the fused join + max per auction on the heap,
 *       snapshotted through {@link OwnedState}. A live auction keeps (dateTime, expires, category,
 *       max); a key without its auction keeps its pending bids. Auctions are retired when the
 *       watermark passes expires, pending bids when it passes their dateTime; retired ids are kept
 *       for the auction_unique guard. Changes of the max are coalesced and emitted as
 *       (category, previous max or NONE, new max) on every watermark and before every barrier.
 *   <li>{@link AvgPerCategory}, keyed by category: (sum, count) per category on the heap, emitted
 *       as an upsert on every watermark, before every barrier and at end of input.
 * </ol>
 * Guards: {@code auction_unique} (a second auction for a seen id) and {@code no_split_late} (a
 * record at or behind the operator's watermark that could hit evicted state) throw.
 */
public final class Q4Job {
    static final RowType OUT = Plumbing.row(new String[] {"category", "final"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    static final TypeInformation<Tuple3<Long, Long, Long>> CHANGE = Types.TUPLE(Types.LONG, Types.LONG, Types.LONG);

    /** "No previous maximum" in a change record (Flink tuples cannot hold null fields). */
    static final long NONE = Long.MIN_VALUE;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<Ev> events = Plumbing.events(env, a)
            .transform("prefilter-auctions-and-bids", TypeInformation.of(Ev.class), new PreFilter());

        DataStream<Tuple3<Long, Long, Long>> changes = events
            .keyBy(e -> e.k, Types.LONG)
            .transform("join-max-per-auction", CHANGE, new JoinMax());

        DataStream<RowData> rows = changes
            .keyBy(t -> t.f0, Types.LONG)
            .transform("avg-per-category", InternalTypeInfo.of(OUT), new AvgPerCategory());

        Plumbing.sink(rows, OUT, new String[] {"category"}, a);
        env.execute(a.get("job-name"));
    }

    /** Projected event: auction (k=id, t=dateTime, x=expires, y=category) or bid (k=auction, t=dateTime, x=price). */
    public static final class Ev {
        public boolean auction;
        public long k, t, x, y;

        public Ev() {}
    }

    /** Chained to the source: drops persons, keeps only the summary's fields. Reuses its output (serialized at the shuffle). */
    static final class Project implements FlatMapFunction<RowData, Ev> {
        private transient Ev ev;

        @Override
        public void flatMap(RowData e, Collector<Ev> out) {
            int type = e.getInt(Plumbing.EVENT_TYPE);
            if (type == Plumbing.PERSON) {
                return;
            }
            if (ev == null) {
                ev = new Ev();
            }
            if (type == Plumbing.AUCTION) {
                RowData r = e.getRow(Plumbing.AUCTION_ROW, 10);
                ev.auction = true;
                ev.k = r.getLong(Plumbing.A_ID);
                ev.t = r.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                ev.x = r.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond();
                ev.y = r.getLong(Plumbing.A_CATEGORY);
            } else {
                RowData r = e.getRow(Plumbing.BID_ROW, 7);
                ev.auction = false;
                ev.k = r.getLong(Plumbing.B_AUCTION);
                ev.t = r.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
                ev.x = r.getLong(Plumbing.B_PRICE);
                ev.y = 0;
            }
            out.collect(ev);
        }
    }

    /**
     * Chained to the source, before the shuffle: drops persons, projects to {@link Ev}, and drops bids that provably
     * cannot change the output. For auctions this subtask has seen it
     * keeps (dateTime, expires, max forwarded price) in a direct-mapped primitive cache: a bid outside the interval (under auction_unique, which the
     * keyed operator guards) or not above the max already forwarded cannot change the auction's MAX; a bid after expires is outside the
     * interval, so stale slots need no eviction. Not state: a lost or overwritten slot only forwards more bids.
     */
    static final class PreFilter extends AbstractStreamOperator<Ev> implements OneInputStreamOperator<RowData, Ev> {
        /** Direct-mapped cache slots (a colliding auction overwrites: it only forwards more bids). */
        private static final int BITS = 17, SLOTS = 1 << BITS;
        private transient Ev ev;
        private transient StreamRecord<Ev> rec;
        private transient long[] ids, starts, ends, maxes;
        private transient boolean[] used;

        @Override
        public void open() throws Exception {
            super.open();
            ev = new Ev();
            rec = new StreamRecord<>(ev);
            ids = new long[SLOTS];
            starts = new long[SLOTS];
            ends = new long[SLOTS];
            maxes = new long[SLOTS];
            used = new boolean[SLOTS];
        }

        private static int slot(long id) {
            return (int) ((id * 0x9E3779B97F4A7C15L) >>> (64 - BITS));
        }

        @Override
        public void processElement(StreamRecord<RowData> r) throws Exception {
            RowData e = r.getValue();
            int type = e.getInt(Plumbing.EVENT_TYPE);
            if (type == Plumbing.PERSON) {
                return;
            }
            if (type == Plumbing.AUCTION) {
                RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                ev.auction = true;
                ev.k = a.getLong(Plumbing.A_ID);
                ev.t = a.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                ev.x = a.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond();
                ev.y = a.getLong(Plumbing.A_CATEGORY);
                int i = slot(ev.k);
                if (!used[i] || ids[i] != ev.k) {
                    used[i] = true;
                    ids[i] = ev.k;
                    starts[i] = ev.t;
                    ends[i] = ev.x;
                    maxes[i] = NONE;
                }
                output.collect(rec);
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long id = b.getLong(Plumbing.B_AUCTION);
            long t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            long p = b.getLong(Plumbing.B_PRICE);
            int i = slot(id);
            if (used[i] && ids[i] == id) {
                if (t < starts[i] || t > ends[i] || p <= maxes[i]) {
                    return;
                }
                maxes[i] = p;
            }
            ev.auction = false;
            ev.k = id;
            ev.t = t;
            ev.x = p;
            ev.y = 0;
            output.collect(rec);
        }
    }

    /** Per-key summary of the fused join + max: a live auction, or the pending bids of a key without its auction. */
    static final class Auc {
        final long id;
        boolean auction;
        long dt, exp, cat, max = NONE, emitted = NONE;
        long[] pb;
        int pn;
        /** Smallest bid time queued in pendingByTime for this key (NONE: not queued). */
        long qmin = NONE;
        boolean inDirty;

        Auc(long id) {
            this.id = id;
        }

        void addPending(long t, long p) {
            if (pb == null) {
                pb = new long[4];
            } else if (pn * 2 == pb.length) {
                pb = java.util.Arrays.copyOf(pb, pb.length * 2);
            }
            pb[pn * 2] = t;
            pb[pn * 2 + 1] = p;
            pn++;
        }
    }

    /** Open-addressing map from auction id to its summary (linear probing, backward-shift deletion). */
    static final class AucMap {
        private long[] keys = new long[1 << 16];
        private Auc[] vals = new Auc[1 << 16];
        private int size;

        private static int mix(long k) {
            long h = k * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        Auc get(long k) {
            int m = keys.length - 1;
            for (int i = mix(k) & m; ; i = (i + 1) & m) {
                Auc v = vals[i];
                if (v == null) {
                    return null;
                }
                if (keys[i] == k) {
                    return v;
                }
            }
        }

        void put(long k, Auc a) {
            if ((size + 1) * 2 > keys.length) {
                long[] ok = keys;
                Auc[] ov = vals;
                keys = new long[ok.length * 2];
                vals = new Auc[ok.length * 2];
                size = 0;
                for (int i = 0; i < ok.length; i++) {
                    if (ov[i] != null) {
                        put(ok[i], ov[i]);
                    }
                }
            }
            int m = keys.length - 1;
            for (int i = mix(k) & m; ; i = (i + 1) & m) {
                if (vals[i] == null) {
                    keys[i] = k;
                    vals[i] = a;
                    size++;
                    return;
                }
                if (keys[i] == k) {
                    vals[i] = a;
                    return;
                }
            }
        }

        void remove(long k) {
            int m = keys.length - 1;
            int i = mix(k) & m;
            while (true) {
                if (vals[i] == null) {
                    return;
                }
                if (keys[i] == k) {
                    break;
                }
                i = (i + 1) & m;
            }
            vals[i] = null;
            size--;
            // backward shift: move later entries of the probe run into the gap
            int gap = i;
            for (int j = (i + 1) & m; vals[j] != null; j = (j + 1) & m) {
                int home = mix(keys[j]) & m;
                boolean movable = gap <= j ? (home <= gap || home > j) : (home <= gap && home > j);
                if (movable) {
                    keys[gap] = keys[j];
                    vals[gap] = vals[j];
                    vals[j] = null;
                    gap = j;
                }
            }
        }
    }

    /** Open-addressing set of longs (retired and live auction ids, for the auction_unique guard). */
    static final class LongSet {
        private long[] keys = new long[1 << 16];
        private int size;
        private boolean hasZero;

        private static int mix(long k) {
            long h = k * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        boolean contains(long k) {
            if (k == 0) {
                return hasZero;
            }
            int m = keys.length - 1;
            for (int i = mix(k) & m; ; i = (i + 1) & m) {
                long v = keys[i];
                if (v == k) {
                    return true;
                }
                if (v == 0) {
                    return false;
                }
            }
        }

        void add(long k) {
            if (k == 0) {
                hasZero = true;
                return;
            }
            if ((size + 1) * 2 > keys.length) {
                long[] old = keys;
                keys = new long[old.length * 2];
                size = 0;
                for (long v : old) {
                    if (v != 0) {
                        insert(v);
                    }
                }
            }
            insert(k);
        }

        private void insert(long k) {
            int m = keys.length - 1;
            for (int i = mix(k) & m; ; i = (i + 1) & m) {
                long v = keys[i];
                if (v == k) {
                    return;
                }
                if (v == 0) {
                    keys[i] = k;
                    size++;
                    return;
                }
            }
        }
    }

    /** Keyed by auction id: join + MAX per auction, with retirement on the watermark. */
    static final class JoinMax extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
        implements OneInputStreamOperator<Ev, Tuple3<Long, Long, Long>>, BoundedOneInput {
        private static final byte LIVE = 0, PENDING = 1, RETIRED = 2;

        private transient AucMap map;
        private transient LongSet seen;
        private transient PriorityQueue<Auc> byExpires;
        /** (bid dateTime, auction id) of pending bids, by dateTime. */
        private transient PriorityQueue<long[]> pendingByTime;
        private transient ArrayList<Auc> dirty;
        private transient long wm;
        private transient OwnedState st;
        private transient Tuple3<Long, Long, Long> outT;
        private transient StreamRecord<Tuple3<Long, Long, Long>> outR;

        @Override
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            map = new AucMap();
            seen = new LongSet();
            byExpires = new PriorityQueue<>((x, y) -> Long.compare(x.exp, y.exp));
            pendingByTime = new PriorityQueue<>((x, y) -> Long.compare(x[0], y[0]));
            dirty = new ArrayList<>();
            wm = Long.MIN_VALUE;
            outT = new Tuple3<>();
            outR = new StreamRecord<>(outT);
            st = OwnedState.create(this, "auctions", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    Auc s = map.get(id);
                    if (s != null) {
                        if (s.auction) {
                            out.writeByte(LIVE);
                            out.writeLong(s.dt);
                            out.writeLong(s.exp);
                            out.writeLong(s.cat);
                            out.writeLong(s.max);
                        } else {
                            out.writeByte(PENDING);
                            out.writeInt(s.pn);
                            for (int i = 0; i < s.pn * 2; i++) {
                                out.writeLong(s.pb[i]);
                            }
                        }
                        return true;
                    }
                    if (seen.contains(id)) {
                        out.writeByte(RETIRED);
                        return true;
                    }
                    return false;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    byte tag = in.readByte();
                    if (tag == RETIRED) {
                        seen.add(id);
                        return;
                    }
                    Auc s = new Auc(id);
                    if (tag == LIVE) {
                        s.auction = true;
                        s.dt = in.readLong();
                        s.exp = in.readLong();
                        s.cat = in.readLong();
                        s.max = in.readLong();
                        s.emitted = s.max;
                        seen.add(id);
                        byExpires.add(s);
                    } else {
                        int n = in.readInt();
                        for (int i = 0; i < n; i++) {
                            long t = in.readLong();
                            s.addPending(t, in.readLong());
                            queuePending(s, t);
                        }
                    }
                    map.put(id, s);
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Ev> r) throws Exception {
            Ev e = r.getValue();
            long id = e.k;
            if (e.auction) {
                if (seen.contains(id)) {
                    throw new IllegalStateException("guard: auction_unique: auction " + id + " seen twice");
                }
                if (e.t <= wm) {
                    throw new IllegalStateException("guard: no_split_late: auction " + id + " at " + e.t
                        + " is at or behind the watermark " + wm);
                }
                seen.add(id);
                Auc s = map.get(id);
                if (s == null) {
                    s = new Auc(id);
                    map.put(id, s);
                }
                s.auction = true;
                s.dt = e.t;
                s.exp = e.x;
                s.cat = e.y;
                for (int i = 0; i < s.pn; i++) {
                    long t = s.pb[i * 2], p = s.pb[i * 2 + 1];
                    if (t >= s.dt && t <= s.exp && p > s.max) {
                        s.max = p;
                    }
                }
                s.pb = null;
                s.pn = 0;
                byExpires.add(s);
                if (s.max != NONE) {
                    markDirty(s);
                }
                st.changed(0, id);
                return;
            }
            Auc s = map.get(id);
            if (s == null) {
                if (seen.contains(id)) {
                    // retired: the watermark passed its expires; an on-time bid is after expires and cannot match
                    if (e.t <= wm) {
                        throw new IllegalStateException("guard: no_split_late: bid for retired auction " + id
                            + " at " + e.t + " is at or behind the watermark " + wm);
                    }
                    return;
                }
                s = new Auc(id);
                map.put(id, s);
            }
            if (!s.auction) {
                // a late bid without its auction is kept: an auction that could match it would itself be late
                s.addPending(e.t, e.x);
                queuePending(s, e.t);
                st.changed(0, id);
            } else if (e.t >= s.dt && e.t <= s.exp && e.x > s.max) {
                s.max = e.x;
                markDirty(s);
                st.changed(0, id);
            }
        }

        /** One queue entry per key and smaller time: the queue holds keys, not bids. */
        private void queuePending(Auc s, long t) {
            if (s.qmin == NONE || t < s.qmin) {
                s.qmin = t;
                pendingByTime.add(new long[] {t, s.id});
            }
        }

        private void markDirty(Auc s) {
            if (!s.inDirty) {
                s.inDirty = true;
                dirty.add(s);
            }
        }

        private void flush() {
            for (int i = 0; i < dirty.size(); i++) {
                Auc s = dirty.get(i);
                s.inDirty = false;
                if (s.max != s.emitted) {
                    outT.f0 = s.cat;
                    outT.f1 = s.emitted;
                    outT.f2 = s.max;
                    output.collect(outR);
                    s.emitted = s.max;
                }
            }
            dirty.clear();
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            wm = mark.getTimestamp();
            flush();
            while (!byExpires.isEmpty() && byExpires.peek().exp <= wm) {
                Auc s = byExpires.poll();
                map.remove(s.id);
                st.changedIn(st.keyGroupOf(s.id), 0, s.id);
            }
            while (!pendingByTime.isEmpty() && pendingByTime.peek()[0] <= wm) {
                long id = pendingByTime.poll()[1];
                Auc s = map.get(id);
                if (s == null || s.auction) {
                    continue;
                }
                int n = 0;
                long min = Long.MAX_VALUE;
                for (int i = 0; i < s.pn; i++) {
                    long t = s.pb[i * 2];
                    if (t > wm) {
                        s.pb[n * 2] = t;
                        s.pb[n * 2 + 1] = s.pb[i * 2 + 1];
                        n++;
                        min = Math.min(min, t);
                    }
                }
                s.qmin = NONE;
                if (n > 0) {
                    queuePending(s, min);
                }
                if (n != s.pn) {
                    s.pn = n;
                    if (n == 0) {
                        map.remove(id);
                    }
                    st.changedIn(st.keyGroupOf(id), 0, id);
                }
            }
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            super.prepareSnapshotPreBarrier(checkpointId);
            flush();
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

    /** Keyed by category: sum and count of per-auction maxima, emitted as an upsert. */
    static final class AvgPerCategory extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData>, BoundedOneInput {
        private transient HashMap<Long, long[]> sums;
        private transient HashSet<Long> dirty;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            sums = new HashMap<>();
            dirty = new HashSet<>();
            st = OwnedState.create(this, "categories", new OwnedState.Codec() {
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
                    sums.put(id, new long[] {in.readLong(), in.readLong()});
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) throws Exception {
            Tuple3<Long, Long, Long> c = r.getValue();
            long cat = c.f0;
            long[] sc = sums.get(cat);
            if (sc == null) {
                sc = new long[2];
                sums.put(cat, sc);
            }
            if (c.f1 != NONE) {
                sc[0] -= c.f1;
            } else {
                sc[1]++;
            }
            sc[0] += c.f2;
            st.changed(0, cat);
            dirty.add(cat);
        }

        private void flush() {
            for (Long cat : dirty) {
                long[] sc = sums.get(cat);
                output.collect(new StreamRecord<>(GenericRowData.of(cat, sc[0] / sc[1])));
            }
            dirty.clear();
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            flush();
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            super.prepareSnapshotPreBarrier(checkpointId);
            flush();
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
}
