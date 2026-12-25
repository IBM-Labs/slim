// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.InternalTimer;
import org.apache.flink.streaming.api.operators.InternalTimerService;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Triggerable;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;

/**
 * Nexmark q4 (average closing price per category), see q4.sql and stage1-4.
 *
 * <ol>
 *   <li>{@link Project}, chained to the source: drops persons, projects auctions and bids to {@link Ev}.
 *   <li>{@link JoinMax}, keyed by auction id: join + MAX(price) fused in Flink keyed state: live auctions
 *       (retired by an event-time timer once the watermark reaches expires), pending bids (dropped by a timer once
 *       the watermark reaches their time), and a seen flag per auction id (guard of auction_unique; tells retired
 *       from future auctions). It emits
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

    /**
     * Join + MAX per auction, keyed by auction id; all state in Flink keyed state, retirement on Flink event-time
     * timers (rung r2).
     */
    static final class JoinMax extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
            implements OneInputStreamOperator<Ev, Tuple3<Long, Long, Long>>, BoundedOneInput,
            Triggerable<Long, VoidNamespace> {
        static final int T = 0, X = 1, MAX = 2, CAT = 3;

        // live auction: {dateTime, expires, max, category}; retired by its timer at expires
        private transient ValueState<long[]> live;
        // pending bids: (time, price) pairs; each dropped by its timer at time
        private transient ValueState<long[]> pend;
        // seen auction id (guard of auction_unique; tells retired from future auctions), never cleared
        private transient ValueState<Boolean> seen;
        private transient InternalTimerService<VoidNamespace> timers;
        // per-category deltas since the last flush
        private transient long[] dSum, dCnt;
        private transient int[] dCats;
        private transient int nCats;
        private transient long wm;
        // per key group: the largest operator watermark checkpointed for it (survives restore and rescale)
        private transient long[] kgWm;
        private transient int maxPar;
        private transient KeyGroupRange range;
        // {key group, watermark} of every key group of the snapshot (union: every subtask reads all of them)
        private transient ListState<long[]> wmState;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            dSum = new long[16];
            dCnt = new long[16];
            dCats = new int[16];
            wm = Long.MIN_VALUE;
            maxPar = getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks();
            range = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(maxPar,
                getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            kgWm = new long[maxPar];
            Arrays.fill(kgWm, Long.MIN_VALUE);
            wmState = ctx.getOperatorStateStore().getUnionListState(new ListStateDescriptor<>("wm", long[].class));
            for (long[] e : wmState.get()) {
                int kg = (int) e[0];
                if (range.contains(kg)) {
                    kgWm[kg] = Math.max(kgWm[kg], e[1]);
                }
            }
        }

        @Override
        public void open() throws Exception {
            super.open();
            live = getRuntimeContext().getState(new ValueStateDescriptor<>("live", long[].class));
            pend = getRuntimeContext().getState(new ValueStateDescriptor<>("pending", long[].class));
            seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Boolean.class));
            timers = getInternalTimerService("retire", VoidNamespaceSerializer.INSTANCE, this);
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

        /** Offers a bid (t, p) to live auction a; returns true if its max changed. */
        private boolean offer(long[] a, long t, long p) {
            if (t < a[T] || t > a[X] || (a[MAX] != NONE && p <= a[MAX])) {
                return false;
            }
            if (a[MAX] == NONE) {
                addDelta((int) a[CAT], p, 1);
            } else {
                addDelta((int) a[CAT], p - a[MAX], 0);
            }
            a[MAX] = p;
            return true;
        }

        @Override
        public void processElement(StreamRecord<Ev> r) throws Exception {
            Ev e = r.getValue();
            long id = e.id;
            long late = Math.max(wm, kgWm[KeyGroupRangeAssignment.assignToKeyGroup(id, maxPar)]);
            if (e.cat >= 0) {
                if (seen.value() != null || live.value() != null) {
                    throw new IllegalStateException("guard: auction_unique: auction id " + id + " repeated");
                }
                if (e.t <= late) {
                    throw new IllegalStateException("guard: no_split_late: auction " + id + " at " + e.t
                        + " at or behind the watermark " + late);
                }
                seen.update(Boolean.TRUE);
                long[] a = new long[] {e.t, e.x, NONE, e.cat};
                timers.registerEventTimeTimer(VoidNamespace.INSTANCE, e.x);
                long[] l = pend.value();
                if (l != null) {
                    for (int i = 0; i < l.length; i += 2) {
                        offer(a, l[i], l[i + 1]);
                    }
                    pend.clear();
                }
                live.update(a);
                return;
            }
            long[] a = live.value();
            if (a != null) {
                if (offer(a, e.t, e.x)) {
                    live.update(a);
                }
                return;
            }
            if (seen.value() != null) {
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
            long[] l = pend.value();
            if (l == null) {
                l = new long[] {e.t, e.x};
            } else {
                l = Arrays.copyOf(l, l.length + 2);
                l[l.length - 2] = e.t;
                l[l.length - 1] = e.x;
            }
            pend.update(l);
            timers.registerEventTimeTimer(VoidNamespace.INSTANCE, e.t);
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            // retirement emits nothing and leaves the deltas alone, so flushing before it is the same as after it
            flush();
            if (w > wm) {
                wm = w;
                // fires the retirement timers <= w (onEventTime), then forwards the watermark
                super.processWatermark(mark);
            } else {
                output.emitWatermark(mark);
            }
        }

        /** Timer of the current auction id at its expires or at a pending bid's time: retires what w has reached. */
        @Override
        public void onEventTime(InternalTimer<Long, VoidNamespace> timer) throws Exception {
            long w = wm;
            long[] a = live.value();
            if (a != null && a[X] <= w) {
                live.clear();
            }
            long[] l = pend.value();
            if (l == null) {
                return;
            }
            int k = 0;
            for (int i = 0; i < l.length; i += 2) {
                if (l[i] > w) {
                    l[k++] = l[i];
                    l[k++] = l[i + 1];
                }
            }
            if (k != l.length) {
                if (k == 0) {
                    pend.clear();
                } else {
                    pend.update(Arrays.copyOf(l, k));
                }
            }
        }

        @Override
        public void onProcessingTime(InternalTimer<Long, VoidNamespace> timer) {
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            flush();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            ArrayList<long[]> l = new ArrayList<>();
            for (int kg = range.getStartKeyGroup(); kg <= range.getEndKeyGroup(); kg++) {
                long v = Math.max(wm, kgWm[kg]);
                if (v != Long.MIN_VALUE) {
                    l.add(new long[] {kg, v});
                }
            }
            wmState.update(l);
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
