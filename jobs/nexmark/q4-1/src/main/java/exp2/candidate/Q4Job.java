// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.OpenContext;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;

/**
 * Nexmark q4 (average closing price per category), see q4.sql and stage1-4.
 *
 * <ol>
 *   <li>{@link Project}, chained to the source: drops persons, projects auctions and bids to {@link Ev}.
 *   <li>{@link JoinMax}, keyed by auction id: join + MAX(price) fused on the heap (OwnedState): live auctions
 *       (retired once the watermark reaches expires), pending bids (dropped once the watermark reaches their time),
 *       and a bitmap of seen auction ids (guard of auction_unique; tells retired from future auctions). It emits
 *       per-category deltas (category, d sum, d count) of the per-auction maxima, flushed on the watermark, before
 *       a checkpoint barrier and at end of input.
 *   <li>{@link AvgPerCategory}, keyed by category: sum and count, emits the upsert (category, sum / count).
 * </ol>
 */
public final class Q4Job {
    static final RowType OUT = Plumbing.row(new String[] {"category", "final"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    static final TypeInformation<Tuple3<Long, Long, Long>> DELTA = Types.TUPLE(Types.LONG, Types.LONG, Types.LONG);

    static final long NONE = Long.MIN_VALUE;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<Ev> events = Plumbing.events(env, a)
            .flatMap(new Project())
            .returns(Ev.class)
            .name("project");

        DataStream<Tuple3<Long, Long, Long>> deltas = events
            .keyBy(e -> e.id, Types.LONG)
            .transform("join-max", DELTA, new JoinMax());

        DataStream<RowData> rows = deltas
            .keyBy(t -> t.f0, Types.LONG)
            .process(new AvgPerCategory())
            .returns(InternalTypeInfo.of(OUT))
            .name("avg-per-category");

        Plumbing.sink(rows, OUT, new String[] {"category"}, a);
        env.execute(a.get("job-name"));
    }

    static final class Project implements FlatMapFunction<RowData, Ev> {
        // Projection only: no record is dropped or cached here, so nothing upstream of JoinMax's guards acts on a
        // record they may still reject.
        private transient Ev ev;

        @Override
        public void flatMap(RowData e, Collector<Ev> out) {
            if (ev == null) {
                ev = new Ev();
            }
            int type = e.getInt(Plumbing.EVENT_TYPE);
            if (type == Plumbing.BID) {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                ev.id = b.getLong(Plumbing.B_AUCTION);
                ev.t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
                ev.x = b.getLong(Plumbing.B_PRICE);
                ev.cat = -1;
                out.collect(ev);
            } else if (type == Plumbing.AUCTION) {
                RowData r = e.getRow(Plumbing.AUCTION_ROW, 10);
                ev.id = r.getLong(Plumbing.A_ID);
                ev.t = r.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                ev.x = r.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond();
                ev.cat = (int) r.getLong(Plumbing.A_CATEGORY);
                out.collect(ev);
            }
        }
    }

    /** Join + MAX per auction, keyed by auction id; state on the heap, checkpointed through OwnedState. */
    static final class JoinMax extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
            implements OneInputStreamOperator<Ev, Tuple3<Long, Long, Long>>, BoundedOneInput {
        static final int LIVE = 0, PENDING = 1, SEEN = 2, WM = 3;
        static final int PAGE_BITS = 12;

        // live auctions: id -> slot
        private transient LongIntMap live;
        private transient long[] aT, aX, aMax;
        private transient int[] aCat, free;
        private transient int nFree, nSlots;
        private transient LongHeap expiries;
        // pending bids: id -> slot of a (time, price) list
        private transient LongIntMap pend;
        private transient long[][] pList;
        private transient int[] pN, pFree;
        private transient int nPFree, nPSlots;
        private transient LongHeap pendTimes;
        // seen auction ids: page (id >> 12) -> 4096-bit page
        private transient LongIntMap pageIdx;
        private transient ArrayList<long[]> pages;
        // per-category deltas since the last flush
        private transient long[] dSum, dCnt;
        private transient int[] dCats;
        private transient int nCats;
        private transient long wm;
        // per key group: the largest operator watermark checkpointed for it (survives restore and rescale)
        private transient long[] kgWm;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            live = new LongIntMap(1 << 14);
            aT = new long[1 << 14];
            aX = new long[1 << 14];
            aMax = new long[1 << 14];
            aCat = new int[1 << 14];
            free = new int[1 << 14];
            expiries = new LongHeap();
            pend = new LongIntMap(1 << 14);
            pList = new long[1 << 14][];
            pN = new int[1 << 14];
            pFree = new int[1 << 14];
            pendTimes = new LongHeap();
            pageIdx = new LongIntMap(1 << 10);
            pages = new ArrayList<>();
            dSum = new long[16];
            dCnt = new long[16];
            dCats = new int[16];
            wm = Long.MIN_VALUE;
            kgWm = new long[Plumbing.MAX_PARALLELISM];
            Arrays.fill(kgWm, Long.MIN_VALUE);
            st = OwnedState.create(this, "auctions", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == LIVE) {
                        int s = live.get(id);
                        if (s < 0) {
                            return false;
                        }
                        out.writeLong(aT[s]);
                        out.writeLong(aX[s]);
                        out.writeLong(aMax[s]);
                        out.writeInt(aCat[s]);
                        return true;
                    }
                    if (part == WM) {
                        out.writeLong(Math.max(wm, kgWm[kg]));
                        return true;
                    }
                    if (part == PENDING) {
                        int s = pend.get(id);
                        if (s < 0) {
                            return false;
                        }
                        out.writeInt(pN[s]);
                        for (int i = 0; i < pN[s]; i++) {
                            out.writeLong(pList[s][i]);
                        }
                        return true;
                    }
                    int pi = pageIdx.get(id);
                    if (pi < 0) {
                        return false;
                    }
                    long[] page = pages.get(pi);
                    int cnt = 0;
                    short[] offs = new short[1 << PAGE_BITS];
                    long base = id << PAGE_BITS;
                    for (int w = 0; w < page.length; w++) {
                        long bits = page[w];
                        while (bits != 0) {
                            int b = Long.numberOfTrailingZeros(bits);
                            bits &= bits - 1;
                            int off = w * 64 + b;
                            if (st.keyGroupOf(base + off) == kg) {
                                offs[cnt++] = (short) off;
                            }
                        }
                    }
                    if (cnt == 0) {
                        return false;
                    }
                    out.writeInt(cnt);
                    for (int i = 0; i < cnt; i++) {
                        out.writeShort(offs[i]);
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == WM) {
                        kgWm[kg] = Math.max(kgWm[kg], in.readLong());
                    } else if (part == LIVE) {
                        int s = newSlot();
                        aT[s] = in.readLong();
                        aX[s] = in.readLong();
                        aMax[s] = in.readLong();
                        aCat[s] = in.readInt();
                        live.put(id, s);
                        expiries.add(aX[s], id);
                    } else if (part == PENDING) {
                        int n = in.readInt();
                        int s = newPSlot(Math.max(4, n));
                        for (int i = 0; i < n; i++) {
                            pList[s][i] = in.readLong();
                        }
                        pN[s] = n;
                        pend.put(id, s);
                        for (int i = 0; i < n; i += 2) {
                            pendTimes.add(pList[s][i], id);
                        }
                    } else {
                        int n = in.readInt();
                        long base = id << PAGE_BITS;
                        for (int i = 0; i < n; i++) {
                            setSeen(base + (in.readShort() & 0xFFFF));
                        }
                    }
                }
            });
        }

        private int newSlot() {
            if (nFree > 0) {
                return free[--nFree];
            }
            if (nSlots == aT.length) {
                int n = nSlots * 2;
                aT = Arrays.copyOf(aT, n);
                aX = Arrays.copyOf(aX, n);
                aMax = Arrays.copyOf(aMax, n);
                aCat = Arrays.copyOf(aCat, n);
                free = Arrays.copyOf(free, n);
            }
            return nSlots++;
        }

        private int newPSlot(int cap) {
            int s;
            if (nPFree > 0) {
                s = pFree[--nPFree];
            } else {
                if (nPSlots == pList.length) {
                    int n = nPSlots * 2;
                    pList = Arrays.copyOf(pList, n);
                    pN = Arrays.copyOf(pN, n);
                    pFree = Arrays.copyOf(pFree, n);
                }
                s = nPSlots++;
            }
            if (pList[s] == null || pList[s].length < cap) {
                pList[s] = new long[cap];
            }
            pN[s] = 0;
            return s;
        }

        private boolean seen(long id) {
            int pi = pageIdx.get(id >> PAGE_BITS);
            if (pi < 0) {
                return false;
            }
            int off = (int) (id & ((1 << PAGE_BITS) - 1));
            return (pages.get(pi)[off >>> 6] & (1L << off)) != 0;
        }

        private void setSeen(long id) {
            long p = id >> PAGE_BITS;
            int pi = pageIdx.get(p);
            if (pi < 0) {
                pi = pages.size();
                pages.add(new long[1 << (PAGE_BITS - 6)]);
                pageIdx.put(p, pi);
            }
            int off = (int) (id & ((1 << PAGE_BITS) - 1));
            pages.get(pi)[off >>> 6] |= 1L << off;
        }

        private void addDelta(int cat, long sum, long cnt) {
            for (int i = 0; i < nCats; i++) {
                if (dCats[i] == cat) {
                    dSum[i] += sum;
                    dCnt[i] += cnt;
                    return;
                }
            }
            if (nCats == dCats.length) {
                dCats = Arrays.copyOf(dCats, nCats * 2);
                dSum = Arrays.copyOf(dSum, nCats * 2);
                dCnt = Arrays.copyOf(dCnt, nCats * 2);
            }
            dCats[nCats] = cat;
            dSum[nCats] = sum;
            dCnt[nCats++] = cnt;
        }

        private void flush() {
            for (int i = 0; i < nCats; i++) {
                if (dSum[i] != 0 || dCnt[i] != 0) {
                    output.collect(new StreamRecord<>(Tuple3.of((long) dCats[i], dSum[i], dCnt[i])));
                }
            }
            nCats = 0;
        }

        /** Offers a bid (t, p) to live auction slot s; returns true if its max changed. */
        private boolean offer(int s, long t, long p) {
            if (t < aT[s] || t > aX[s] || (aMax[s] != NONE && p <= aMax[s])) {
                return false;
            }
            if (aMax[s] == NONE) {
                addDelta(aCat[s], p, 1);
            } else {
                addDelta(aCat[s], p - aMax[s], 0);
            }
            aMax[s] = p;
            return true;
        }

        @Override
        public void processElement(StreamRecord<Ev> r) throws Exception {
            Ev e = r.getValue();
            long id = e.id;
            long late = Math.max(wm, kgWm[st.currentKeyGroup()]);
            if (e.cat >= 0) {
                if (seen(id) || live.get(id) >= 0) {
                    throw new IllegalStateException("guard: auction_unique: auction id " + id + " repeated");
                }
                if (e.t <= late) {
                    throw new IllegalStateException("guard: no_split_late: auction " + id + " at " + e.t
                        + " at or behind the watermark " + late);
                }
                setSeen(id);
                st.changed(SEEN, id >> PAGE_BITS);
                int s = newSlot();
                aT[s] = e.t;
                aX[s] = e.x;
                aMax[s] = NONE;
                aCat[s] = e.cat;
                live.put(id, s);
                expiries.add(e.x, id);
                int ps = pend.remove(id);
                if (ps >= 0) {
                    long[] l = pList[ps];
                    for (int i = 0; i < pN[ps]; i += 2) {
                        offer(s, l[i], l[i + 1]);
                    }
                    pFree[nPFree++] = ps;
                    st.changed(PENDING, id);
                }
                st.changed(LIVE, id);
                return;
            }
            int s = live.get(id);
            if (s >= 0) {
                if (offer(s, e.t, e.x)) {
                    st.changed(LIVE, id);
                }
                return;
            }
            if (seen(id)) {
                // retired: its expires is at or behind the watermark, so an on-time bid cannot match
                if (e.t <= late) {
                    throw new IllegalStateException("guard: no_split_late: bid at " + e.t + " for retired auction "
                        + id + " at or behind the watermark " + late);
                }
                return;
            }
            if (e.t <= late) {
                // only an auction with dateTime <= t could match it, and such an auction would itself be late
                return;
            }
            int ps = pend.get(id);
            if (ps < 0) {
                ps = newPSlot(4);
                pend.put(id, ps);
            } else if (pN[ps] + 2 > pList[ps].length) {
                pList[ps] = Arrays.copyOf(pList[ps], pList[ps].length * 2);
            }
            pList[ps][pN[ps]++] = e.t;
            pList[ps][pN[ps]++] = e.x;
            pendTimes.add(e.t, id);
            st.changed(PENDING, id);
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            if (w > wm) {
                wm = w;
                while (expiries.size() > 0 && expiries.minTime() <= w) {
                    long id = expiries.minId();
                    expiries.poll();
                    int s = live.remove(id);
                    if (s >= 0) {
                        free[nFree++] = s;
                        st.changedIn(st.keyGroupOf(id), LIVE, id);
                    }
                }
                while (pendTimes.size() > 0 && pendTimes.minTime() <= w) {
                    long id = pendTimes.minId();
                    pendTimes.poll();
                    int s = pend.get(id);
                    if (s < 0) {
                        continue;
                    }
                    long[] l = pList[s];
                    int k = 0;
                    for (int i = 0; i < pN[s]; i += 2) {
                        if (l[i] > w) {
                            l[k++] = l[i];
                            l[k++] = l[i + 1];
                        }
                    }
                    if (k != pN[s]) {
                        pN[s] = k;
                        if (k == 0) {
                            pend.remove(id);
                            pFree[nPFree++] = s;
                        }
                        st.changedIn(st.keyGroupOf(id), PENDING, id);
                    }
                }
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
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            if (wm != Long.MIN_VALUE) {
                for (int kg = st.keyGroups().getStartKeyGroup(); kg <= st.keyGroups().getEndKeyGroup(); kg++) {
                    st.changedIn(kg, WM, 0);
                }
            }
            st.snapshot();
        }

        @Override
        public void endInput() {
            flush();
        }
    }

    /** Keyed by category: sum and count of the per-auction maxima; emits the upsert row on each change. */
    static final class AvgPerCategory extends KeyedProcessFunction<Long, Tuple3<Long, Long, Long>, RowData> {
        private transient ValueState<long[]> sumCount;

        @Override
        public void open(OpenContext ctx) {
            sumCount = getRuntimeContext().getState(new ValueStateDescriptor<>("sumCount", TypeInformation.of(long[].class)));
        }

        @Override
        public void processElement(Tuple3<Long, Long, Long> c, Context ctx, Collector<RowData> out) throws Exception {
            long[] sc = sumCount.value();
            if (sc == null) {
                sc = new long[2];
            }
            sc[0] += c.f1;
            sc[1] += c.f2;
            sumCount.update(sc);
            if (sc[1] > 0) {
                out.collect(GenericRowData.of(ctx.getCurrentKey(), sc[0] / sc[1]));
            }
        }
    }
}
