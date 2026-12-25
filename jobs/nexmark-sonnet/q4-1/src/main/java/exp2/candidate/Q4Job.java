// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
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
import java.util.HashMap;
import java.util.Map;

/**
 * Nexmark q4. Pre-filter/projection chained to the source (persons dropped, rows projected to long[]),
 * then {@link MaxPerAuction} (heap open-addressing table of live auctions, pending early bids, bitset of seen ids,
 * all through OwnedState; changes of an auction max are emitted as per-category (sum, count) deltas, flushed on
 * watermark, barrier or record count; auctions are evicted when the watermark passes expiry), then {@link AvgPerCategory} (5 keys, managed state).
 */
public final class Q4Job {
    static final RowType OUT = Plumbing.row(new String[] {"category", "final"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    static TypeInformation<long[]> longs() {
        return org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<long[]> events = Plumbing.events(env, a)
            .flatMap((RowData e, Collector<long[]> out) -> {
                int t = e.getInt(Plumbing.EVENT_TYPE);
                if (t == Plumbing.BID) {
                    RowData b = e.getRow(Plumbing.BID_ROW, 7);
                    out.collect(new long[] {b.getLong(Plumbing.B_AUCTION), Rows.millis(b, Plumbing.B_DATE_TIME),
                        b.getLong(Plumbing.B_PRICE)});
                } else if (t == Plumbing.AUCTION) {
                    RowData x = e.getRow(Plumbing.AUCTION_ROW, 10);
                    out.collect(new long[] {x.getLong(Plumbing.A_ID), x.getLong(Plumbing.A_CATEGORY),
                        Rows.millis(x, Plumbing.A_DATE_TIME), Rows.millis(x, Plumbing.A_EXPIRES)});
                }
            })
            .returns(longs())
            .name("auctions-and-bids");

        DataStream<long[]> deltas = events
            .keyBy(v -> v[0])
            .transform("max-per-auction", longs(), new MaxPerAuction());

        DataStream<RowData> rows = deltas
            .keyBy(t -> t[0])
            .process(new AvgPerCategory())
            .returns(InternalTypeInfo.of(OUT))
            .name("avg-per-category");

        Plumbing.sink(rows, OUT, new String[] {"category"}, a);
        env.execute(a.get("job-name"));
    }

    /** Heap-ordered (time, id) pairs on primitive arrays. */
    static final class Heap {
        long[] t = new long[1024], id = new long[1024];
        int n;

        void push(long time, long key) {
            if (n == t.length) {
                t = Arrays.copyOf(t, n * 2);
                id = Arrays.copyOf(id, n * 2);
            }
            int i = n++;
            while (i > 0) {
                int p = (i - 1) >> 1;
                if (t[p] <= time) break;
                t[i] = t[p];
                id[i] = id[p];
                i = p;
            }
            t[i] = time;
            id[i] = key;
        }

        void pop() {
            n--;
            if (n == 0) return;
            long time = t[n], key = id[n];
            int i = 0;
            while (true) {
                int c = 2 * i + 1;
                if (c >= n) break;
                if (c + 1 < n && t[c + 1] < t[c]) c++;
                if (t[c] >= time) break;
                t[i] = t[c];
                id[i] = id[c];
                i = c;
            }
            t[i] = time;
            id[i] = key;
        }
    }

    static final class MaxPerAuction extends AbstractStreamOperator<long[]> implements OneInputStreamOperator<long[], long[]> {
        static final long NONE = Long.MIN_VALUE;
        static final int PAGE_SHIFT = 12;

        // live auctions: open addressing, linear probing, key 0 = empty (key stored as id + 1)
        private transient long[] keys, lo, mx;
        private transient int[] span;
        private transient byte[] cat;
        private transient int size, mask;
        private transient Heap liveHeap, pendHeap;
        private transient HashMap<Long, long[]> pending;
        private transient HashMap<Long, long[]>[] seen;
        private transient long[] dSum, dCnt;
        private transient boolean dirtyDelta;
        private transient int sinceFlush;
        private transient int start;
        private transient long wm;
        private transient OwnedState st;

        private void alloc(int cap) {
            keys = new long[cap];
            lo = new long[cap];
            mx = new long[cap];
            span = new int[cap];
            cat = new byte[cap];
            mask = cap - 1;
            size = 0;
        }

        private int find(long id) {
            long k = id + 1;
            int i = mix(id) & mask;
            while (true) {
                long c = keys[i];
                if (c == k) return i;
                if (c == 0) return -1;
                i = (i + 1) & mask;
            }
        }

        private static int mix(long id) {
            long h = id * 0x9E3779B97F4A7C15L;
            return (int) (h >>> 32);
        }

        private int insert(long id) {
            if (size * 2 >= keys.length) grow();
            long k = id + 1;
            int i = mix(id) & mask;
            while (keys[i] != 0) {
                if (keys[i] == k) return i;
                i = (i + 1) & mask;
            }
            keys[i] = k;
            size++;
            return i;
        }

        private void grow() {
            long[] ok = keys, ol = lo, om = mx;
            int[] os = span;
            byte[] oc = cat;
            alloc(ok.length * 2);
            for (int j = 0; j < ok.length; j++) {
                if (ok[j] != 0) {
                    int i = mix(ok[j] - 1) & mask;
                    while (keys[i] != 0) i = (i + 1) & mask;
                    keys[i] = ok[j];
                    lo[i] = ol[j];
                    mx[i] = om[j];
                    span[i] = os[j];
                    cat[i] = oc[j];
                    size++;
                }
            }
        }

        private void remove(int i) {
            int j = i;
            while (true) {
                j = (j + 1) & mask;
                if (keys[j] == 0) break;
                int h = mix(keys[j] - 1) & mask;
                // can keys[j] move to i?
                if (((j - h) & mask) >= ((j - i) & mask)) {
                    keys[i] = keys[j];
                    lo[i] = lo[j];
                    mx[i] = mx[j];
                    span[i] = span[j];
                    cat[i] = cat[j];
                    i = j;
                }
            }
            keys[i] = 0;
            size--;
        }

        @Override
        @SuppressWarnings("unchecked")
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            int n = org.apache.flink.runtime.state.KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask()).getNumberOfKeyGroups();
            start = org.apache.flink.runtime.state.KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask()).getStartKeyGroup();
            alloc(1 << 12);
            liveHeap = new Heap();
            pendHeap = new Heap();
            pending = new HashMap<>();
            dSum = new long[256];
            dCnt = new long[256];
            seen = new HashMap[n];
            for (int i = 0; i < n; i++) seen[i] = new HashMap<>();
            wm = Long.MIN_VALUE;
            st = OwnedState.create(this, "q4", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == 0) {
                        int i = find(id);
                        if (i < 0) return false;
                        out.writeByte(cat[i]);
                        out.writeLong(lo[i]);
                        out.writeInt(span[i]);
                        out.writeLong(mx[i]);
                        return true;
                    } else if (part == 1) {
                        long[] pg = seen[kg - start].get(id);
                        if (pg == null) return false;
                        for (long w : pg) out.writeLong(w);
                        return true;
                    } else {
                        long[] p = pending.get(id);
                        if (p == null) return false;
                        out.writeInt(p.length);
                        for (long w : p) out.writeLong(w);
                        return true;
                    }
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == 0) {
                        int i = insert(id);
                        cat[i] = in.readByte();
                        lo[i] = in.readLong();
                        span[i] = in.readInt();
                        mx[i] = in.readLong();
                        liveHeap.push(lo[i] + span[i], id);
                    } else if (part == 1) {
                        long[] pg = new long[1 << (PAGE_SHIFT - 6)];
                        for (int k = 0; k < pg.length; k++) pg[k] = in.readLong();
                        seen[kg - start].put(id, pg);
                    } else {
                        long[] p = new long[in.readInt()];
                        for (int k = 0; k < p.length; k++) p[k] = in.readLong();
                        pending.put(id, p);
                        for (int k = 0; k < p.length; k += 2) pendHeap.push(p[k], id);
                    }
                }
            });
        }

        private static IllegalStateException guard(String inv, String msg) {
            return new IllegalStateException("guard: " + inv + ": " + msg);
        }

        @Override
        public void processElement(StreamRecord<long[]> r) {
            long[] v = r.getValue();
            long id = v[0];
            if (v.length == 3) {
                long t = v[1], p = v[2];
                int i = find(id);
                if (i >= 0) {
                    if (t >= lo[i] && t <= lo[i] + span[i] && p > mx[i]) {
                        delta(cat[i] & 0xff, mx[i] == NONE ? p : p - mx[i], mx[i] == NONE ? 1 : 0);
                        mx[i] = p;
                        st.changed(0, id);
                    }
                    return;
                }
                int kg = st.currentKeyGroup() - start;
                long[] pg = seen[kg].get(id >> PAGE_SHIFT);
                long bit = id & ((1 << PAGE_SHIFT) - 1);
                if (pg != null && (pg[(int) (bit >> 6)] >>> (bit & 63) & 1) != 0) {
                    // auction already retired: a bid at or behind the watermark could change its output
                    if (t <= wm) {
                        throw new IllegalStateException("guard: bounded_disorder_4s: bid of retired auction " + id + " at " + t + " <= watermark " + wm);
                    }
                    return;
                }
                if (t <= wm) {
                    return; // its auction, if it ever arrives on time, opens after t: cannot match
                }
                long[] old = pending.get(id);
                long[] nw;
                if (old == null) {
                    nw = new long[] {t, p};
                } else {
                    nw = Arrays.copyOf(old, old.length + 2);
                    nw[old.length] = t;
                    nw[old.length + 1] = p;
                }
                pending.put(id, nw);
                pendHeap.push(t, id);
                st.changed(2, id);
            } else {
                long c = v[1], l = v[2], h = v[3];
                if (l <= wm) {
                    throw new IllegalStateException("guard: bounded_disorder_4s: auction " + id + " at " + l + " <= watermark " + wm);
                }
                int kg = st.currentKeyGroup() - start;
                long[] pg = seen[kg].get(id >> PAGE_SHIFT);
                if (pg == null) {
                    pg = new long[1 << (PAGE_SHIFT - 6)];
                    seen[kg].put(id >> PAGE_SHIFT, pg);
                }
                long bit = id & ((1 << PAGE_SHIFT) - 1);
                if ((pg[(int) (bit >> 6)] >>> (bit & 63) & 1) != 0) {
                    throw new IllegalStateException("guard: auction_ids_unique: auction id " + id + " repeated");
                }
                pg[(int) (bit >> 6)] |= 1L << (bit & 63);
                st.changed(1, id >> PAGE_SHIFT);
                long best = NONE;
                long[] pend = pending.remove(id);
                if (pend != null) {
                    for (int k = 0; k < pend.length; k += 2) {
                        if (pend[k] >= l && pend[k] <= h && pend[k + 1] > best) best = pend[k + 1];
                    }
                    st.changed(2, id);
                }
                if (c < 0 || c > 255) {
                    throw new IllegalStateException("category out of range: " + c);
                }
                if (best != NONE) delta((int) c, best, 1);
                int i = insert(id);
                cat[i] = (byte) c;
                lo[i] = l;
                span[i] = (int) (h - l);
                mx[i] = best;
                liveHeap.push(h, id);
                st.changed(0, id);
            }
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            if (w > wm) {
                wm = w;
                while (liveHeap.n > 0 && liveHeap.t[0] <= w) {
                    long id = liveHeap.id[0];
                    liveHeap.pop();
                    int i = find(id);
                    if (i < 0) continue;
                    remove(i);
                    st.changedIn(KeyGroupRangeAssignment.assignToKeyGroup((Object) id, Plumbing.MAX_PARALLELISM), 0, id);
                }
                while (pendHeap.n > 0 && pendHeap.t[0] <= w) {
                    long id = pendHeap.id[0];
                    pendHeap.pop();
                    long[] p = pending.get(id);
                    if (p == null) continue;
                    int keep = 0;
                    for (int k = 0; k < p.length; k += 2) {
                        if (p[k] > w) {
                            p[keep++] = p[k];
                            p[keep++] = p[k + 1];
                        }
                    }
                    if (keep == p.length) continue;
                    if (keep == 0) pending.remove(id); else pending.put(id, Arrays.copyOf(p, keep));
                    st.changedIn(KeyGroupRangeAssignment.assignToKeyGroup((Object) id, Plumbing.MAX_PARALLELISM), 2, id);
                }
                flush();
            }
            super.processWatermark(mark);
        }

        private void delta(int c, long dsum, long dcnt) {
            dSum[c] += dsum;
            dCnt[c] += dcnt;
            dirtyDelta = true;
            if (++sinceFlush >= 8192) flush();
        }

        private void flush() {
            sinceFlush = 0;
            if (!dirtyDelta) return;
            dirtyDelta = false;
            for (int c = 0; c < 256; c++) {
                if (dSum[c] != 0 || dCnt[c] != 0) {
                    output.collect(new StreamRecord<>(new long[] {c, dSum[c], dCnt[c]}));
                    dSum[c] = 0;
                    dCnt[c] = 0;
                }
            }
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

    /** Keyed by category: sum and count of per-auction maxima; applies (category, dsum, dcount) deltas. */
    static final class AvgPerCategory extends KeyedProcessFunction<Long, long[], RowData> {
        private transient ValueState<long[]> sumCount;

        @Override
        public void open(OpenContext ctx) {
            sumCount = getRuntimeContext().getState(new ValueStateDescriptor<>("sumCount", TypeInformation.of(long[].class)));
        }

        @Override
        public void processElement(long[] d, Context ctx, Collector<RowData> out) throws Exception {
            long[] sc = sumCount.value();
            if (sc == null) sc = new long[2];
            sc[0] += d[1];
            sc[1] += d[2];
            sumCount.update(sc);
            if (sc[1] > 0) out.collect(GenericRowData.of(ctx.getCurrentKey(), sc[0] / sc[1]));
        }
    }
}
