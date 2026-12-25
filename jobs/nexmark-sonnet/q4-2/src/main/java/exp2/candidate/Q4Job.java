// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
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
import java.util.Arrays;
import java.util.Map;

/**
 * Nexmark q4. Source side: persons are dropped and auctions/bids projected to primitive long[] (chained to the source).
 * {@link Fused} (keyed by auction id) joins and maxes on a heap open-addressing table, retires auctions and pending
 * bids by the watermark, and emits per-category (sum, count) deltas; {@link Avg} (keyed by category) keeps the
 * (sum, count) and emits the upsert (category, sum / count) before each barrier, on watermarks and at the end.
 */
public final class Q4Job {
    static final RowType OUT = Plumbing.row(new String[] {"category", "final"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        TypeInformation<long[]> LONGS = PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO;
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<long[]> events = Plumbing.events(env, a)
            .flatMap(new Project())
            .returns(LONGS)
            .name("auctions-and-bids");

        DataStream<long[]> deltas = events
            .keyBy(r -> r[0])
            .transform("fused-join-max", LONGS, new Fused());

        DataStream<RowData> rows = deltas
            .keyBy(r -> r[0])
            .transform("avg-per-category", InternalTypeInfo.of(OUT), new Avg());

        Plumbing.sink(rows, OUT, new String[] {"category"}, a);
        env.execute(a.get("job-name"));
    }

    /** Auction: {id, start, expires, category}; bid: {auction, dateTime, price}. */
    static final class Project implements FlatMapFunction<RowData, long[]> {
        @Override
        public void flatMap(RowData e, Collector<long[]> out) {
            int type = e.getInt(Plumbing.EVENT_TYPE);
            if (type == Plumbing.BID) {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                out.collect(new long[] {b.getLong(Plumbing.B_AUCTION),
                    b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond(), b.getLong(Plumbing.B_PRICE)});
            } else if (type == Plumbing.AUCTION) {
                RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                out.collect(new long[] {a.getLong(Plumbing.A_ID),
                    a.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond(),
                    a.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond(), a.getLong(Plumbing.A_CATEGORY)});
            }
        }
    }

    static final byte PENDING = 1, LIVE = 2, LIVE_MAX = 3;

    static final class Fused extends AbstractStreamOperator<long[]> implements OneInputStreamOperator<long[], long[]> {
        // open-addressing table by auction id
        private transient long[] keys, start, exp, cat, mx, ph;
        private transient byte[] flag;
        private transient int mask, size;
        // pending bids: ring of nodes, absolute positions head..tail
        private transient long[] nid, nt, np, nnext;
        private transient boolean[] nalive;
        private transient long head, tail;
        // min-heap of (expires, id) of live auctions
        private transient long[] hx, hi;
        private transient int hn;
        // category deltas since the last flush
        private transient long[] dcat, dsum, dcnt;
        private transient int dn;
        private transient long wm = Long.MIN_VALUE;
        private transient OwnedState st;
        // ids of every auction seen (auction_unique guard): open-addressing set, 0 = empty slot (ids are > 0)
        private transient long[] seen;
        private transient int seenMask, seenSize;
        private transient boolean seenZero;

        private boolean seenHas(long id) {
            if (id == 0) {
                return seenZero;
            }
            int s = hash(id) & seenMask;
            while (seen[s] != 0) {
                if (seen[s] == id) {
                    return true;
                }
                s = (s + 1) & seenMask;
            }
            return false;
        }

        private void seenAdd(long id) {
            if (id == 0) {
                seenZero = true;
                return;
            }
            if ((seenSize + 1) * 2 > seen.length) {
                long[] o = seen;
                seen = new long[o.length * 2];
                seenMask = seen.length - 1;
                for (long v : o) {
                    if (v != 0) {
                        int s = hash(v) & seenMask;
                        while (seen[s] != 0) {
                            s = (s + 1) & seenMask;
                        }
                        seen[s] = v;
                    }
                }
            }
            int s = hash(id) & seenMask;
            while (seen[s] != 0) {
                if (seen[s] == id) {
                    return;
                }
                s = (s + 1) & seenMask;
            }
            seen[s] = id;
            seenSize++;
        }

        @Override
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            seen = new long[1 << 12];
            seenMask = seen.length - 1;
            allocTable(1 << 12);
            int pc = 1 << 12;
            nid = new long[pc]; nt = new long[pc]; np = new long[pc]; nnext = new long[pc]; nalive = new boolean[pc];
            hx = new long[1 << 12]; hi = new long[1 << 12];
            dcat = new long[16]; dsum = new long[16]; dcnt = new long[16];
            st = OwnedState.create(this, "auctions", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == 1) {
                        return seenHas(id);
                    }
                    int s = find(id);
                    if (s < 0) {
                        return false;
                    }
                    out.writeByte(flag[s]);
                    if (flag[s] != PENDING) {
                        out.writeLong(start[s]);
                        out.writeLong(exp[s]);
                        out.writeLong(cat[s]);
                        if (flag[s] == LIVE_MAX) {
                            out.writeLong(mx[s]);
                        }
                    }
                    int n = 0;
                    for (long p = ph[s]; p >= 0; p = nnext[(int) (p & (nid.length - 1))]) {
                        n++;
                    }
                    out.writeInt(n);
                    for (long p = ph[s]; p >= 0; p = nnext[(int) (p & (nid.length - 1))]) {
                        int i = (int) (p & (nid.length - 1));
                        out.writeLong(nt[i]);
                        out.writeLong(np[i]);
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == 1) {
                        seenAdd(id);
                        return;
                    }
                    int s = insert(id);
                    byte f = in.readByte();
                    flag[s] = f;
                    if (f != PENDING) {
                        start[s] = in.readLong();
                        exp[s] = in.readLong();
                        cat[s] = in.readLong();
                        if (f == LIVE_MAX) {
                            mx[s] = in.readLong();
                        }
                        heapPush(exp[s], id);
                    }
                    int n = in.readInt();
                    for (int k = 0; k < n; k++) {
                        long t = in.readLong(), p = in.readLong();
                        addNode(s, id, t, p);
                    }
                }
            });
        }

        private void allocTable(int cap) {
            keys = new long[cap]; start = new long[cap]; exp = new long[cap]; cat = new long[cap];
            mx = new long[cap]; ph = new long[cap]; flag = new byte[cap];
            mask = cap - 1;
            size = 0;
        }

        private static int hash(long id) {
            return (int) ((id * 0x9E3779B97F4A7C15L) >>> 32);
        }

        private int find(long id) {
            int s = hash(id) & mask;
            while (flag[s] != 0) {
                if (keys[s] == id) {
                    return s;
                }
                s = (s + 1) & mask;
            }
            return -1;
        }

        /** Slot of id, created as an empty PENDING entry if absent. */
        private int insert(long id) {
            int s = hash(id) & mask;
            while (flag[s] != 0) {
                if (keys[s] == id) {
                    return s;
                }
                s = (s + 1) & mask;
            }
            if ((size + 1) * 2 > mask + 1) {
                grow();
                return insert(id);
            }
            keys[s] = id;
            flag[s] = PENDING;
            ph[s] = -1;
            size++;
            return s;
        }

        private void grow() {
            long[] ok = keys, os = start, oe = exp, oc = cat, om = mx, op = ph;
            byte[] of = flag;
            allocTable(of.length * 2);
            for (int i = 0; i < of.length; i++) {
                if (of[i] != 0) {
                    int s = hash(ok[i]) & mask;
                    while (flag[s] != 0) {
                        s = (s + 1) & mask;
                    }
                    keys[s] = ok[i]; start[s] = os[i]; exp[s] = oe[i]; cat[s] = oc[i]; mx[s] = om[i];
                    ph[s] = op[i]; flag[s] = of[i];
                    size++;
                }
            }
        }

        private void remove(int s) {
            flag[s] = 0;
            size--;
            int i = (s + 1) & mask;
            while (flag[i] != 0) {
                int h = hash(keys[i]) & mask;
                if (((i - h) & mask) >= ((i - s) & mask)) {
                    keys[s] = keys[i]; start[s] = start[i]; exp[s] = exp[i]; cat[s] = cat[i]; mx[s] = mx[i];
                    ph[s] = ph[i]; flag[s] = flag[i];
                    flag[i] = 0;
                    s = i;
                }
                i = (i + 1) & mask;
            }
        }

        private void addNode(int s, long id, long t, long p) {
            if (tail - head == nid.length) {
                growRing();
            }
            int m = nid.length - 1;
            int i = (int) (tail & m);
            nid[i] = id; nt[i] = t; np[i] = p; nnext[i] = ph[s]; nalive[i] = true;
            ph[s] = tail++;
        }

        private void growRing() {
            int n = nid.length * 2;
            long[] a = new long[n], b = new long[n], c = new long[n], d = new long[n];
            boolean[] e = new boolean[n];
            int om = nid.length - 1;
            for (long p = head; p < tail; p++) {
                int o = (int) (p & om), i = (int) (p & (n - 1));
                a[i] = nid[o]; b[i] = nt[o]; c[i] = np[o]; d[i] = nnext[o]; e[i] = nalive[o];
            }
            nid = a; nt = b; np = c; nnext = d; nalive = e;
        }

        private void heapPush(long x, long id) {
            if (hn == hx.length) {
                hx = Arrays.copyOf(hx, hn * 2);
                hi = Arrays.copyOf(hi, hn * 2);
            }
            int i = hn++;
            while (i > 0) {
                int p = (i - 1) >> 1;
                if (hx[p] <= x) {
                    break;
                }
                hx[i] = hx[p]; hi[i] = hi[p];
                i = p;
            }
            hx[i] = x; hi[i] = id;
        }

        private void heapPop() {
            hn--;
            if (hn == 0) {
                return;
            }
            long x = hx[hn], id = hi[hn];
            int i = 0;
            while (true) {
                int c = 2 * i + 1;
                if (c >= hn) {
                    break;
                }
                if (c + 1 < hn && hx[c + 1] < hx[c]) {
                    c++;
                }
                if (hx[c] >= x) {
                    break;
                }
                hx[i] = hx[c]; hi[i] = hi[c];
                i = c;
            }
            hx[i] = x; hi[i] = id;
        }

        private void delta(long c, long ds, long dc) {
            for (int i = 0; i < dn; i++) {
                if (dcat[i] == c) {
                    dsum[i] += ds;
                    dcnt[i] += dc;
                    return;
                }
            }
            if (dn == dcat.length) {
                dcat = Arrays.copyOf(dcat, dn * 2);
                dsum = Arrays.copyOf(dsum, dn * 2);
                dcnt = Arrays.copyOf(dcnt, dn * 2);
            }
            dcat[dn] = c; dsum[dn] = ds; dcnt[dn] = dc;
            dn++;
        }

        private void flush() {
            for (int i = 0; i < dn; i++) {
                if (dsum[i] != 0 || dcnt[i] != 0) {
                    output.collect(new StreamRecord<>(new long[] {dcat[i], dsum[i], dcnt[i]}));
                }
            }
            dn = 0;
        }

        /** Offers price p at time t to live auction slot s (the max, and the category delta). */
        private void offer(int s, long t, long p) {
            if (t < start[s] || t > exp[s]) {
                return;
            }
            if (flag[s] == LIVE) {
                flag[s] = LIVE_MAX;
                mx[s] = p;
                delta(cat[s], p, 1);
            } else if (p > mx[s]) {
                delta(cat[s], p - mx[s], 0);
                mx[s] = p;
            }
        }

        @Override
        public void processElement(StreamRecord<long[]> record) {
            long[] r = record.getValue();
            long id = r[0];
            if (r.length == 3) {
                long t = r[1], p = r[2];
                int s = find(id);
                if (s >= 0 && flag[s] != PENDING) {
                    if (t < start[s] || t > exp[s]) {
                        return;
                    }
                    offer(s, t, p);
                    st.changed(id);
                    return;
                }
                if (t <= wm) {
                    throw new IllegalStateException("guard: bounded_disorder_4s: bid of auction " + id + " at " + t
                        + " is at or behind the watermark " + wm + " and its auction is not live");
                }
                s = insert(id);
                addNode(s, id, t, p);
                st.changed(id);
            } else {
                long t = r[1];
                if (t <= wm) {
                    throw new IllegalStateException("guard: bounded_disorder_4s: auction " + id + " at " + t
                        + " is at or behind the watermark " + wm);
                }
                if (seenHas(id)) {
                    throw new IllegalStateException("guard: auction_unique: a second auction with id " + id);
                }
                seenAdd(id);
                st.changed(1, id);
                int s = insert(id);
                flag[s] = LIVE;
                start[s] = t;
                exp[s] = r[2];
                cat[s] = r[3];
                int m = nid.length - 1;
                for (long p = ph[s]; p >= 0; ) {
                    int i = (int) (p & m);
                    nalive[i] = false;
                    offer(s, nt[i], np[i]);
                    p = nnext[i];
                }
                ph[s] = -1;
                heapPush(exp[s], id);
                st.changed(id);
            }
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            wm = Math.max(wm, mark.getTimestamp());
            // live auctions whose expiry the watermark has reached
            while (hn > 0 && hx[0] <= wm) {
                long id = hi[0], x = hx[0];
                heapPop();
                int s = find(id);
                if (s >= 0 && flag[s] != PENDING && exp[s] == x) {
                    remove(s);
                    st.changedIn(st.keyGroupOf(id), 0, id);
                }
            }
            // pending bids the watermark has reached
            int m = nid.length - 1;
            while (head < tail) {
                int i = (int) (head & m);
                if (nalive[i]) {
                    if (nt[i] > wm) {
                        break;
                    }
                    long id = nid[i];
                    int s = find(id);
                    long prev = -1;
                    for (long p = ph[s]; p != head; p = nnext[(int) (p & m)]) {
                        prev = p;
                    }
                    if (prev < 0) {
                        ph[s] = nnext[i];
                    } else {
                        nnext[(int) (prev & m)] = nnext[i];
                    }
                    if (flag[s] == PENDING && ph[s] < 0) {
                        remove(s);
                    }
                    st.changedIn(st.keyGroupOf(id), 0, id);
                }
                head++;
            }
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
    }

    /** Keyed by category: (sum, count) of the per-auction maxima; emits the upsert of the changed categories. */
    static final class Avg extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<long[], RowData>, BoundedOneInput {
        private transient java.util.HashMap<Long, long[]> sc;
        private transient java.util.HashSet<Long> dirty;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            sc = new java.util.HashMap<>();
            dirty = new java.util.HashSet<>();
            st = OwnedState.create(this, "category", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    long[] v = sc.get(id);
                    if (v == null) {
                        return false;
                    }
                    out.writeLong(v[0]);
                    out.writeLong(v[1]);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    sc.put(id, new long[] {in.readLong(), in.readLong()});
                }
            });
        }

        @Override
        public void processElement(StreamRecord<long[]> record) {
            long[] d = record.getValue();
            long[] v = sc.computeIfAbsent(d[0], k -> new long[2]);
            v[0] += d[1];
            v[1] += d[2];
            st.changed(d[0]);
            dirty.add(d[0]);
        }

        private void emit() {
            for (long c : dirty) {
                long[] v = sc.get(c);
                if (v[1] != 0) {
                    output.collect(new StreamRecord<>(GenericRowData.of(c, v[0] / v[1])));
                }
            }
            dirty.clear();
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            emit();
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            emit();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void snapshotState(StateSnapshotContext context) throws Exception {
            super.snapshotState(context);
            st.snapshot();
        }

        @Override
        public void endInput() {
            emit();
        }
    }
}
