// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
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
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;

/**
 * Nexmark q5 (see q5.sql): HOP(2 s, 10 s) count per auction, rows at the window's maximum.
 *
 * <p>Stage 3 summaries: per (auction, 2 s slice) a count (auction_bids); per window the max and the tied auctions
 * (max_join). Stage 4 layout: per subtask a few open slices, each a primitive open-addressing auction -> count map,
 * snapshotted through OwnedState with part = slice index, dropped as a part once the last window using it fired.
 *
 * <p>Pipeline: source -> PreAgg (chained; keeps bids only, projects to (auction, slice), pre-counts; flushes on
 * watermark, barrier, end of input, or when its buffer fills) -> keyBy auction -> Slices (window counts; on the
 * watermark fires each window: local max + ties) -> keyBy window -> MaxJoin (merges the partial maxima, emits at the
 * window's end on the watermark). No correctness invariants (Stage 2), so no guards: windows drop late records.
 */
public final class Q5Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "num"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    /** Output key (none: append-only). A method, not a static array field. */
    static String[] key() {
        return new String[0];
    }

    static final long SLICE = 2000;
    static final int SLICES_PER_WINDOW = 5;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        TypeInformation<Tuple3<Long, Long, Integer>> preType = Types.TUPLE(Types.LONG, Types.LONG, Types.INT);
        TypeInformation<Tuple3<Long, Long, long[]>> partType =
            Types.TUPLE(Types.LONG, Types.LONG, Types.PRIMITIVE_ARRAY(Types.LONG));

        DataStream<Tuple3<Long, Long, Integer>> pre = events.transform("preagg", preType, new PreAgg());
        DataStream<Tuple3<Long, Long, long[]>> parts = pre
            .keyBy(t -> t.f0, Types.LONG)
            .transform("slices", partType, new Slices());
        DataStream<RowData> rows = parts
            .keyBy(t -> t.f0, Types.LONG)
            .process(new MaxJoin())
            .returns(InternalTypeInfo.of(OUT));

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** Before the shuffle: bids only, (auction, slice) counted in a small buffer. Holds no state across barriers. */
    static final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Integer>>
            implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Integer>>, BoundedOneInput {
        private static final int CAP = 1 << 12, MASK = CAP - 1, LIMIT = CAP / 4;
        private transient long[] ka, ks;
        private transient int[] cnt;
        private transient int[] used;
        private transient int size;
        private transient Tuple3<Long, Long, Integer> out;
        private transient StreamRecord<Tuple3<Long, Long, Integer>> rec;

        @Override
        public void open() throws Exception {
            super.open();
            ka = new long[CAP];
            ks = new long[CAP];
            cnt = new int[CAP];
            used = new int[LIMIT + 1];
            out = new Tuple3<>();
            rec = new StreamRecord<>(out);
        }

        @Override
        public void processElement(StreamRecord<RowData> r) throws Exception {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long auction = b.getLong(Plumbing.B_AUCTION);
            long s = Math.floorDiv(b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond(), SLICE);
            long h = (auction * 0x9E3779B97F4A7C15L) ^ (s * 0xC2B2AE3D27D4EB4FL);
            int i = (int) (h ^ (h >>> 29)) & MASK;
            while (true) {
                if (cnt[i] == 0) {
                    ka[i] = auction;
                    ks[i] = s;
                    cnt[i] = 1;
                    used[size++] = i;
                    if (size >= LIMIT) {
                        flush();
                    }
                    return;
                }
                if (ka[i] == auction && ks[i] == s) {
                    cnt[i]++;
                    return;
                }
                i = (i + 1) & MASK;
            }
        }

        private void flush() {
            for (int j = 0; j < size; j++) {
                int i = used[j];
                out.f0 = ka[i];
                out.f1 = ks[i];
                out.f2 = cnt[i];
                cnt[i] = 0;
                output.collect(rec);
            }
            size = 0;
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

    /** Open-addressing auction -> count map (keys > Long.MIN_VALUE). */
    static final class LongIntMap {
        static final long EMPTY = Long.MIN_VALUE;
        long[] keys;
        int[] vals;
        int size, mask;

        LongIntMap(int cap) {
            alloc(cap);
        }

        private void alloc(int cap) {
            keys = new long[cap];
            Arrays.fill(keys, EMPTY);
            vals = new int[cap];
            mask = cap - 1;
            size = 0;
        }

        static int hash(long k) {
            long h = k * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        void add(long k, int d) {
            int i = hash(k) & mask;
            while (true) {
                long x = keys[i];
                if (x == k) {
                    vals[i] += d;
                    return;
                }
                if (x == EMPTY) {
                    keys[i] = k;
                    vals[i] = d;
                    if (++size * 2 > keys.length) {
                        grow();
                    }
                    return;
                }
                i = (i + 1) & mask;
            }
        }

        int get(long k) {
            int i = hash(k) & mask;
            while (true) {
                long x = keys[i];
                if (x == k) {
                    return vals[i];
                }
                if (x == EMPTY) {
                    return 0;
                }
                i = (i + 1) & mask;
            }
        }

        private void grow() {
            long[] ok = keys;
            int[] ov = vals;
            alloc(ok.length * 2);
            for (int i = 0; i < ok.length; i++) {
                if (ok[i] != EMPTY) {
                    add(ok[i], ov[i]);
                }
            }
        }

        void clear() {
            if (size > 0) {
                Arrays.fill(keys, EMPTY);
                size = 0;
            }
        }
    }

    /** Keyed by auction: per open slice an auction -> count map; fires windows on the watermark. */
    static final class Slices extends AbstractStreamOperator<Tuple3<Long, Long, long[]>>
            implements OneInputStreamOperator<Tuple3<Long, Long, Integer>, Tuple3<Long, Long, long[]>> {
        private transient TreeMap<Long, LongIntMap> slices;
        private transient ArrayDeque<LongIntMap> pool;
        private transient long lastS;
        private transient LongIntMap lastMap;
        private transient long wm;
        private transient long firedE;          // min over the subtask's key groups of the last window fired
        private transient long[] firedKg;       // per key group (restored: a rescale merges key groups that fired apart)
        private transient int kgStart;
        static final long FIRED_PART = Long.MIN_VALUE;
        private transient LongIntMap sum;
        private transient long[] ties;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            slices = new TreeMap<>();
            pool = new ArrayDeque<>();
            sum = new LongIntMap(1 << 12);
            ties = new long[16];
            lastS = Long.MIN_VALUE;
            wm = Long.MIN_VALUE;
            firedE = Long.MIN_VALUE / 4;
            org.apache.flink.runtime.state.KeyGroupRange kgr =
                org.apache.flink.runtime.state.KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                    Plumbing.MAX_PARALLELISM, getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            kgStart = kgr.getStartKeyGroup();
            firedKg = new long[kgr.getNumberOfKeyGroups()];
            Arrays.fill(firedKg, Long.MIN_VALUE / 4);
            st = OwnedState.create(this, "slices", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == FIRED_PART) {
                        out.writeLong(firedKg[kg - kgStart]);
                        return true;
                    }
                    LongIntMap m = slices.get(part);
                    if (m == null) {
                        return false;
                    }
                    int c = m.get(id);
                    if (c == 0) {
                        return false;
                    }
                    out.writeInt(c);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == FIRED_PART) {
                        firedKg[kg - kgStart] = Math.max(firedKg[kg - kgStart], in.readLong());
                        return;
                    }
                    slice(part).add(id, in.readInt());
                }
            });
            firedE = Long.MAX_VALUE;
            for (long f : firedKg) {
                firedE = Math.min(firedE, f);
            }
        }

        private LongIntMap slice(long s) {
            if (s == lastS) {
                return lastMap;
            }
            LongIntMap m = slices.get(s);
            if (m == null) {
                m = pool.isEmpty() ? new LongIntMap(1 << 12) : pool.pop();
                slices.put(s, m);
            }
            lastS = s;
            lastMap = m;
            return m;
        }

        @Override
        public void processElement(StreamRecord<Tuple3<Long, Long, Integer>> r) throws Exception {
            Tuple3<Long, Long, Integer> t = r.getValue();
            long s = t.f1;
            // as Flink's slicing window operator: a record whose first window has fired is dropped
            if ((s + 1) * SLICE - 1 <= wm || s + 1 <= firedE) {
                return;
            }
            long auction = t.f0;
            slice(s).add(auction, t.f2);
            st.changed(s, auction);
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            wm = Math.max(wm, mark.getTimestamp());
            while (!slices.isEmpty()) {
                long first = slices.firstKey();
                long e = Math.max(firedE + 1, first + 1);
                if (e > Long.MAX_VALUE / SLICE - 1 || e * SLICE - 1 > wm) {
                    break;
                }
                boolean uneven = false;
                for (long f : firedKg) {
                    uneven |= f >= e;
                }
                fire(e, uneven);
                for (int k = 0; k < firedKg.length; k++) {
                    if (firedKg[k] < e) {
                        firedKg[k] = e;
                        st.changedIn(kgStart + k, FIRED_PART, 0);
                    }
                }
                firedE = e;
                while (!slices.isEmpty() && slices.firstKey() + SLICES_PER_WINDOW <= firedE) {
                    Map.Entry<Long, LongIntMap> x = slices.pollFirstEntry();
                    x.getValue().clear();
                    pool.push(x.getValue());
                    st.dropPart(x.getKey());
                    if (x.getKey() == lastS) {
                        lastS = Long.MIN_VALUE;
                        lastMap = null;
                    }
                }
            }
            super.processWatermark(mark);
        }

        /** Window ending at e * SLICE: slices e-5 .. e-1. Emits (end, local max, tied auctions). */
        private void fire(long e, boolean uneven) {
            LongIntMap acc = null;
            int nIn = 0;
            for (long s = e - SLICES_PER_WINDOW; s < e; s++) {
                LongIntMap m = slices.get(s);
                if (m != null && m.size > 0) {
                    nIn++;
                    acc = m;
                }
            }
            if (nIn == 0) {
                return;
            }
            if (nIn > 1 || uneven) {
                sum.clear();
                for (long s = e - SLICES_PER_WINDOW; s < e; s++) {
                    LongIntMap m = slices.get(s);
                    if (m != null) {
                        long[] k = m.keys;
                        int[] v = m.vals;
                        for (int i = 0; i < k.length; i++) {
                            if (k[i] != LongIntMap.EMPTY
                                    && (!uneven || firedKg[st.keyGroupOf(k[i]) - kgStart] < e)) {
                                sum.add(k[i], v[i]);
                            }
                        }
                    }
                }
                acc = sum;
            }
            int max = 0, n = 0;
            long[] k = acc.keys;
            int[] v = acc.vals;
            for (int i = 0; i < k.length; i++) {
                if (k[i] != LongIntMap.EMPTY) {
                    int c = v[i];
                    if (c > max) {
                        max = c;
                        n = 0;
                    }
                    if (c == max) {
                        if (n == ties.length) {
                            ties = Arrays.copyOf(ties, n * 2);
                        }
                        ties[n++] = k[i];
                    }
                }
            }
            if (max > 0) {
                output.collect(new StreamRecord<>(Tuple3.of(e * SLICE, (long) max, Arrays.copyOf(ties, n))));
            }
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }

    /** Keyed by window end: merges partial (max, ties); emits the tied rows once the watermark passes the end. */
    static final class MaxJoin extends KeyedProcessFunction<Long, Tuple3<Long, Long, long[]>, RowData> {
        private transient ValueState<Long> max;
        private transient ValueState<long[]> ties;

        @Override
        public void open(org.apache.flink.api.common.functions.OpenContext ctx) {
            max = getRuntimeContext().getState(new ValueStateDescriptor<>("max", Types.LONG));
            ties = getRuntimeContext().getState(
                new ValueStateDescriptor<>("ties", org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO));
        }

        @Override
        public void processElement(Tuple3<Long, Long, long[]> t, Context ctx, Collector<RowData> out)
                throws Exception {
            Long m = max.value();
            if (m == null || t.f1 > m) {
                max.update(t.f1);
                ties.update(t.f2.clone());
                ctx.timerService().registerEventTimeTimer(t.f0 - 1);
            } else if (t.f1.longValue() == m) {
                long[] a = ties.value();
                long[] b = Arrays.copyOf(a, a.length + t.f2.length);
                System.arraycopy(t.f2, 0, b, a.length, t.f2.length);
                ties.update(b);
            }
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> out) throws Exception {
            Long m = max.value();
            long[] a = ties.value();
            if (m != null && a != null) {
                for (long auction : a) {
                    out.collect(GenericRowData.of(auction, m));
                }
            }
            max.clear();
            ties.clear();
        }
    }
}
