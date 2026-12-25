// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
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
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Nexmark q4 (average closing price per category), see q4.sql.
 *
 * <ol>
 *   <li>A projection chained to the source drops persons and keeps the few primitive fields the summaries need
 *       ({@link Ev}).
 *   <li>{@link JoinMax}, keyed by auction id: the fused join + MAX of Stage 3, on the heap in the Stage-4 layout
 *       (open-addressing tables over primitive arrays, snapshotted through {@link OwnedState}). It retires an
 *       auction once the watermark passes its expiry, keeps the retired ids (guard of unique_auction) and
 *       pre-aggregates the per-category changes (sum delta, count delta), flushed on every watermark, before every
 *       checkpoint barrier and at end of input.
 *   <li>{@link AvgPerCategory}, keyed by category: sum and count, emits an upsert of (category, sum / count).
 * </ol>
 *
 * <p>Guards: {@code unique_auction} (an auction id seen before, live or retired) and {@code bounded_disorder} (a
 * record at or behind the operator watermark that could change an evicted key) stop the job.
 */
public final class Q4Job {
    static final RowType OUT = Plumbing.row(new String[] {"category", "final"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    /** (category, sum delta, count delta). */
    static final TypeInformation<Tuple3<Long, Long, Long>> DELTA = Types.TUPLE(Types.LONG, Types.LONG, Types.LONG);

    static final long NONE = Long.MIN_VALUE;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<Ev> events = Plumbing.events(env, a)
            .transform("prefilter", TypeInformation.of(Ev.class), new PreFilter());

        DataStream<Tuple3<Long, Long, Long>> deltas = events
            .keyBy(e -> e.id)
            .transform("join-max", DELTA, new JoinMax());

        DataStream<RowData> rows = deltas
            .keyBy(t -> t.f0)
            .transform("avg-per-category", InternalTypeInfo.of(OUT), new AvgPerCategory());

        Plumbing.sink(rows, OUT, new String[] {"category"}, a);
        env.execute(a.get("job-name"));
    }

    /** Projected event: an auction (id, category, dateTime, expires) or a bid (auction, price, dateTime). */
    public static final class Ev {
        public boolean auction;
        public long id;
        /** category of an auction, price of a bid. */
        public long v;
        public long t;
        public long expires;

        public Ev() {}
    }

    /**
     * Chained to the source: drops persons and projects to {@link Ev}. It keeps no state and drops no auction or bid:
     * a bid can only be judged against the auction the guards of {@link JoinMax} admit (a duplicate or late auction
     * set aside there, possibly on another subtask, must not decide which bids are dropped here).
     */
    static final class PreFilter extends AbstractStreamOperator<Ev> implements OneInputStreamOperator<RowData, Ev> {
        private transient Ev ev;
        private transient StreamRecord<Ev> out;

        @Override
        public void open() throws Exception {
            super.open();
            ev = new Ev();
            out = new StreamRecord<>(ev);
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) {
            RowData e = rec.getValue();
            int type = e.getInt(Plumbing.EVENT_TYPE);
            if (type == Plumbing.PERSON) {
                return;
            }
            if (type == Plumbing.AUCTION) {
                RowData r = e.getRow(Plumbing.AUCTION_ROW, 10);
                long id = r.getLong(Plumbing.A_ID);
                ev.auction = true;
                ev.id = id;
                ev.v = r.getLong(Plumbing.A_CATEGORY);
                ev.t = r.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                ev.expires = r.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond();
            } else {
                RowData r = e.getRow(Plumbing.BID_ROW, 7);
                long id = r.getLong(Plumbing.B_AUCTION);
                long p = r.getLong(Plumbing.B_PRICE);
                long t = r.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
                ev.auction = false;
                ev.id = id;
                ev.v = p;
                ev.t = t;
                ev.expires = 0;
            }
            output.collect(out);
        }
    }

    // ------------------------------------------------------------------------------------------------------------

    /** Open-addressing map long -> int slot (linear probing, backward-shift deletion). */
    static final class LongIntMap {
        private long[] keys;
        private int[] vals;
        private boolean[] used;
        private int size, mask;

        LongIntMap(int cap) {
            int n = Integer.highestOneBit(Math.max(16, cap) * 2 - 1);
            keys = new long[n];
            vals = new int[n];
            used = new boolean[n];
            mask = n - 1;
        }

        private static int mix(long k) {
            long h = k * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        int get(long k) {
            int i = mix(k) & mask;
            while (used[i]) {
                if (keys[i] == k) {
                    return vals[i];
                }
                i = (i + 1) & mask;
            }
            return -1;
        }

        void put(long k, int v) {
            if ((size + 1) * 2 > keys.length) {
                grow();
            }
            int i = mix(k) & mask;
            while (used[i]) {
                if (keys[i] == k) {
                    vals[i] = v;
                    return;
                }
                i = (i + 1) & mask;
            }
            used[i] = true;
            keys[i] = k;
            vals[i] = v;
            size++;
        }

        void remove(long k) {
            int i = mix(k) & mask;
            while (used[i]) {
                if (keys[i] == k) {
                    break;
                }
                i = (i + 1) & mask;
            }
            if (!used[i]) {
                return;
            }
            used[i] = false;
            size--;
            int j = i;
            while (true) {
                j = (j + 1) & mask;
                if (!used[j]) {
                    return;
                }
                int h = mix(keys[j]) & mask;
                // move j to i if h is not cyclically in (i, j]
                boolean between = i <= j ? (i < h && h <= j) : (i < h || h <= j);
                if (!between) {
                    keys[i] = keys[j];
                    vals[i] = vals[j];
                    used[i] = true;
                    used[j] = false;
                    i = j;
                }
            }
        }

        private void grow() {
            long[] ok = keys;
            int[] ov = vals;
            boolean[] ou = used;
            int n = keys.length * 2;
            keys = new long[n];
            vals = new int[n];
            used = new boolean[n];
            mask = n - 1;
            size = 0;
            for (int i = 0; i < ok.length; i++) {
                if (ou[i]) {
                    put(ok[i], ov[i]);
                }
            }
        }
    }

    /** Open-addressing set of longs (retired auction ids); insert-only. */
    static final class LongSet {
        private long[] keys;
        private boolean[] used;
        private int size, mask;

        LongSet() {
            keys = new long[1024];
            used = new boolean[1024];
            mask = 1023;
        }

        boolean contains(long k) {
            int i = LongIntMap.mix(k) & mask;
            while (used[i]) {
                if (keys[i] == k) {
                    return true;
                }
                i = (i + 1) & mask;
            }
            return false;
        }

        void add(long k) {
            if ((size + 1) * 2 > keys.length) {
                long[] ok = keys;
                boolean[] ou = used;
                keys = new long[ok.length * 2];
                used = new boolean[ok.length * 2];
                mask = keys.length - 1;
                size = 0;
                for (int i = 0; i < ok.length; i++) {
                    if (ou[i]) {
                        add(ok[i]);
                    }
                }
            }
            int i = LongIntMap.mix(k) & mask;
            while (used[i]) {
                if (keys[i] == k) {
                    return;
                }
                i = (i + 1) & mask;
            }
            used[i] = true;
            keys[i] = k;
            size++;
        }
    }

    /** Retired auction ids of one key group: append-only pages of {@link #PAGE} ids plus a lookup set. */
    static final class Retired {
        static final int PAGE = 512;
        long[][] pages = new long[4][];
        int[] fill = new int[4];
        int last = -1;
        final LongSet set = new LongSet();

        /** Appends id, returns its page number. */
        int add(long id) {
            if (last < 0 || fill[last] == PAGE) {
                ensure(last + 1);
                last++;
                pages[last] = new long[PAGE];
            }
            pages[last][fill[last]++] = id;
            set.add(id);
            return last;
        }

        void ensure(int p) {
            if (p >= pages.length) {
                int n = Math.max(pages.length * 2, p + 1);
                pages = java.util.Arrays.copyOf(pages, n);
                fill = java.util.Arrays.copyOf(fill, n);
            }
        }

        void restorePage(int p, long[] ids, int n) {
            ensure(p);
            pages[p] = ids;
            fill[p] = n;
            last = Math.max(last, p);
            for (int i = 0; i < n; i++) {
                set.add(ids[i]);
            }
        }
    }

    /**
     * Fused join + MAX per auction (keyed by auction id). OwnedState entries: part 0 = live auction
     * [category, dateTime, expires, max]; part 1 = waiting bids [n, (price, dateTime) * n]; part 2 = retired-id page.
     */
    static final class JoinMax extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
        implements OneInputStreamOperator<Ev, Tuple3<Long, Long, Long>>, BoundedOneInput {
        static final long LIVE = 0, WAIT = 1, RET = 2;

        // live auctions: id -> slot over parallel arrays
        private transient LongIntMap live;
        private transient long[] aId, aCat, aStart, aExp, aMax;
        private transient int[] aKg;
        private transient int aN;
        private transient int[] aFree;
        private transient int aFreeN;

        // waiting bids: id -> slot; per slot (price, dateTime) pairs
        private transient LongIntMap wait;
        private transient long[] wId, wMaxT;
        private transient long[][] wBids;
        private transient int[] wCnt, wKg;
        private transient int wN;
        private transient int[] wFree;
        private transient int wFreeN;

        private transient Retired[] retired;
        private transient int kgStart;
        private transient OwnedState st;

        // per-category pending deltas (not state: flushed before every barrier)
        private transient long[] dSum, dCnt;
        private transient boolean[] dTouched;
        private transient HashMap<Long, long[]> dOther;
        private transient boolean dirty;

        private transient long wm;
        private transient Tuple3<Long, Long, Long> outT;
        private transient StreamRecord<Tuple3<Long, Long, Long>> outR;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            KeyGroupRange range = org.apache.flink.runtime.state.KeyGroupRangeAssignment
                .computeKeyGroupRangeForOperatorIndex(
                    getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            kgStart = range.getStartKeyGroup();
            retired = new Retired[range.getNumberOfKeyGroups()];
            for (int i = 0; i < retired.length; i++) {
                retired[i] = new Retired();
            }
            live = new LongIntMap(1 << 14);
            int c = 1 << 12;
            aId = new long[c];
            aCat = new long[c];
            aStart = new long[c];
            aExp = new long[c];
            aMax = new long[c];
            aKg = new int[c];
            aFree = new int[c];
            wait = new LongIntMap(1 << 14);
            wId = new long[c];
            wMaxT = new long[c];
            wBids = new long[c][];
            wCnt = new int[c];
            wKg = new int[c];
            wFree = new int[c];
            dSum = new long[64];
            dCnt = new long[64];
            dTouched = new boolean[64];
            dOther = new HashMap<>();
            wm = Long.MIN_VALUE;
            outT = new Tuple3<>();
            outR = new StreamRecord<>(outT);

            st = OwnedState.create(this, "joinmax", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == LIVE) {
                        int s = live.get(id);
                        if (s < 0) {
                            return false;
                        }
                        out.writeLong(aCat[s]);
                        out.writeLong(aStart[s]);
                        out.writeLong(aExp[s]);
                        out.writeLong(aMax[s]);
                        return true;
                    } else if (part == WAIT) {
                        int s = wait.get(id);
                        if (s < 0) {
                            return false;
                        }
                        int n = wCnt[s];
                        out.writeInt(n);
                        long[] b = wBids[s];
                        for (int i = 0; i < 2 * n; i++) {
                            out.writeLong(b[i]);
                        }
                        return true;
                    } else {
                        Retired r = retired[kg - kgStart];
                        int p = (int) id;
                        if (p > r.last) {
                            return false;
                        }
                        int n = r.fill[p];
                        out.writeInt(n);
                        long[] ids = r.pages[p];
                        for (int i = 0; i < n; i++) {
                            out.writeLong(ids[i]);
                        }
                        return true;
                    }
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == LIVE) {
                        int s = newLive(id, kg);
                        aCat[s] = in.readLong();
                        aStart[s] = in.readLong();
                        aExp[s] = in.readLong();
                        aMax[s] = in.readLong();
                    } else if (part == WAIT) {
                        int n = in.readInt();
                        int s = newWait(id, kg);
                        long[] b = new long[Math.max(4, 2 * n)];
                        long mt = Long.MIN_VALUE;
                        for (int i = 0; i < 2 * n; i++) {
                            b[i] = in.readLong();
                            if ((i & 1) == 1) {
                                mt = Math.max(mt, b[i]);
                            }
                        }
                        wBids[s] = b;
                        wCnt[s] = n;
                        wMaxT[s] = mt;
                    } else {
                        int n = in.readInt();
                        long[] ids = new long[Retired.PAGE];
                        for (int i = 0; i < n; i++) {
                            ids[i] = in.readLong();
                        }
                        retired[kg - kgStart].restorePage((int) id, ids, n);
                    }
                }
            });
        }

        private int newLive(long id, int kg) {
            int s;
            if (aFreeN > 0) {
                s = aFree[--aFreeN];
            } else {
                if (aN == aId.length) {
                    int n = aN * 2;
                    aId = java.util.Arrays.copyOf(aId, n);
                    aCat = java.util.Arrays.copyOf(aCat, n);
                    aStart = java.util.Arrays.copyOf(aStart, n);
                    aExp = java.util.Arrays.copyOf(aExp, n);
                    aMax = java.util.Arrays.copyOf(aMax, n);
                    aKg = java.util.Arrays.copyOf(aKg, n);
                    aFree = java.util.Arrays.copyOf(aFree, n);
                }
                s = aN++;
            }
            aId[s] = id;
            aKg[s] = kg;
            aExp[s] = NONE;
            live.put(id, s);
            return s;
        }

        private int newWait(long id, int kg) {
            int s;
            if (wFreeN > 0) {
                s = wFree[--wFreeN];
            } else {
                if (wN == wId.length) {
                    int n = wN * 2;
                    wId = java.util.Arrays.copyOf(wId, n);
                    wMaxT = java.util.Arrays.copyOf(wMaxT, n);
                    wBids = java.util.Arrays.copyOf(wBids, n);
                    wCnt = java.util.Arrays.copyOf(wCnt, n);
                    wKg = java.util.Arrays.copyOf(wKg, n);
                    wFree = java.util.Arrays.copyOf(wFree, n);
                }
                s = wN++;
            }
            wId[s] = id;
            wKg[s] = kg;
            wCnt[s] = 0;
            wMaxT[s] = Long.MIN_VALUE;
            if (wBids[s] == null) {
                wBids[s] = new long[4];
            }
            wait.put(id, s);
            return s;
        }

        private void freeWait(int s) {
            wait.remove(wId[s]);
            wCnt[s] = 0;
            if (wBids[s].length > 64) {
                wBids[s] = new long[4];
            }
            wFree[wFreeN++] = s;
        }

        private void delta(long cat, long sum, long cnt) {
            dirty = true;
            if (cat >= 0 && cat < 64) {
                int c = (int) cat;
                dSum[c] += sum;
                dCnt[c] += cnt;
                dTouched[c] = true;
            } else {
                long[] d = dOther.computeIfAbsent(cat, k -> new long[2]);
                d[0] += sum;
                d[1] += cnt;
            }
        }

        /** Offers a bid to live slot s; returns true if the max changed. */
        private boolean offer(int s, long t, long p) {
            if (t < aStart[s] || t > aExp[s]) {
                return false;
            }
            long cur = aMax[s];
            if (cur != NONE && p <= cur) {
                return false;
            }
            if (cur == NONE) {
                delta(aCat[s], p, 1);
            } else {
                delta(aCat[s], p - cur, 0);
            }
            aMax[s] = p;
            return true;
        }

        @Override
        public void processElement(StreamRecord<Ev> rec) throws Exception {
            Ev e = rec.getValue();
            long id = e.id;
            if (e.auction) {
                int kg = st.currentKeyGroup();
                if (live.get(id) >= 0 || retired[kg - kgStart].set.contains(id)) {
                    throw new IllegalStateException("guard: unique_auction: auction " + id + " seen twice");
                }
                if (e.t <= wm) {
                    throw new IllegalStateException("guard: bounded_disorder: auction " + id + " behind the watermark " + wm);
                }
                int s = newLive(id, kg);
                aCat[s] = e.v;
                aStart[s] = e.t;
                aExp[s] = e.expires;
                aMax[s] = NONE;
                int w = wait.get(id);
                if (w >= 0) {
                    long[] b = wBids[w];
                    for (int i = 0, n = wCnt[w]; i < n; i++) {
                        offer(s, b[2 * i + 1], b[2 * i]);
                    }
                    freeWait(w);
                    st.changed(WAIT, id);
                }
                if (e.expires <= wm) {
                    retire(s);
                } else {
                    st.changed(LIVE, id);
                }
                return;
            }
            int s = live.get(id);
            if (s >= 0) {
                if (offer(s, e.t, e.v)) {
                    st.changed(LIVE, id);
                }
                return;
            }
            if (e.t <= wm) {
                // the auction is retired or has not arrived; an auction arriving on time has dateTime above wm, so above t
                if (retired[st.currentKeyGroup() - kgStart].set.contains(id)) {
                    throw new IllegalStateException("guard: bounded_disorder: bid of retired auction " + id + " behind " + wm);
                }
                return;
            }
            if (retired[st.currentKeyGroup() - kgStart].set.contains(id)) {
                // on time, so t > wm >= expires: cannot join
                return;
            }
            int w = wait.get(id);
            if (w < 0) {
                w = newWait(id, st.currentKeyGroup());
            }
            int n = wCnt[w];
            long[] b = wBids[w];
            if (2 * n + 2 > b.length) {
                b = java.util.Arrays.copyOf(b, b.length * 2);
                wBids[w] = b;
            }
            b[2 * n] = e.v;
            b[2 * n + 1] = e.t;
            wCnt[w] = n + 1;
            if (e.t > wMaxT[w]) {
                wMaxT[w] = e.t;
            }
            st.changed(WAIT, id);
        }

        private void retire(int s) {
            long id = aId[s];
            int kg = aKg[s];
            live.remove(id);
            aFree[aFreeN++] = s;
            st.changedIn(kg, LIVE, id);
            int p = retired[kg - kgStart].add(id);
            st.changedIn(kg, RET, p);
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            if (w > wm) {
                wm = w;
                sweep();
            }
            flush();
            super.processWatermark(mark);
        }

        private void sweep() {
            for (int s = 0; s < aN; s++) {
                if (aExp[s] != NONE && aExp[s] <= wm && live.get(aId[s]) == s) {
                    retire(s);
                    aExp[s] = NONE;
                }
            }
            for (int s = 0; s < wN; s++) {
                if (wCnt[s] > 0 && wMaxT[s] <= wm) {
                    long id = wId[s];
                    int kg = wKg[s];
                    freeWait(s);
                    st.changedIn(kg, WAIT, id);
                }
            }
        }

        private void flush() {
            if (!dirty) {
                return;
            }
            for (int c = 0; c < 64; c++) {
                if (dTouched[c]) {
                    emit(c, dSum[c], dCnt[c]);
                    dSum[c] = 0;
                    dCnt[c] = 0;
                    dTouched[c] = false;
                }
            }
            for (Map.Entry<Long, long[]> d : dOther.entrySet()) {
                emit(d.getKey(), d.getValue()[0], d.getValue()[1]);
            }
            dOther.clear();
            dirty = false;
        }

        private void emit(long cat, long sum, long cnt) {
            outT.f0 = cat;
            outT.f1 = sum;
            outT.f2 = cnt;
            output.collect(outR);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            flush();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void endInput() {
            flush();
        }
    }

    // ------------------------------------------------------------------------------------------------------------

    /** Keyed by category: dense sum/count arrays for categories in [0, 64), a hash map for others. */
    static final class AvgPerCategory extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData> {
        private transient long[] sum, cnt;
        private transient boolean[] has;
        private transient HashMap<Long, long[]> other;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            sum = new long[64];
            cnt = new long[64];
            has = new boolean[64];
            other = new HashMap<>();
            st = OwnedState.create(this, "avg", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    long[] sc = get(id);
                    if (sc == null) {
                        return false;
                    }
                    out.writeLong(sc[0]);
                    out.writeLong(sc[1]);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    add(id, in.readLong(), in.readLong());
                }
            });
        }

        private long[] get(long c) {
            if (c >= 0 && c < 64) {
                int i = (int) c;
                return has[i] ? new long[] {sum[i], cnt[i]} : null;
            }
            return other.get(c);
        }

        private long add(long c, long s, long n) {
            if (c >= 0 && c < 64) {
                int i = (int) c;
                has[i] = true;
                sum[i] += s;
                cnt[i] += n;
                return cnt[i] == 0 ? NONE : sum[i] / cnt[i];
            }
            long[] sc = other.computeIfAbsent(c, k -> new long[2]);
            sc[0] += s;
            sc[1] += n;
            return sc[1] == 0 ? NONE : sc[0] / sc[1];
        }

        @Override
        public void processElement(StreamRecord<Tuple3<Long, Long, Long>> rec) throws Exception {
            Tuple3<Long, Long, Long> d = rec.getValue();
            long c = d.f0;
            long avg = add(c, d.f1, d.f2);
            st.changed(0, c);
            if (avg != NONE) {
                output.collect(new StreamRecord<>(GenericRowData.of(c, avg)));
            }
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }
}
