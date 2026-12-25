// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Nexmark q7 (see q7.sql).
 *
 * <p>Stage 1 (chained to the source): per subtask and open 10 s window, the local running MAX(price);
 * only bids at or above it are forwarded (a bid below a bid of its own window can never be the window's
 * max, so it joins nothing). Bids dated exactly on a window end also match the window ending there and
 * are forwarded for it too. The local max is a cache: forgetting it (restore) only forwards more bids.
 *
 * <p>Stage 2 (keyed by window end): the window's MAX over its member candidates and the candidates;
 * when the watermark passes the window end, the candidates at the max are emitted and the window is
 * retired. Guard {@code bids_on_time}: a candidate at or behind the operator's watermark stops the job.
 */
public final class Q7Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3), Plumbing.varchar()});

    static String[] key() {
        return new String[0];
    }

    static final long SIZE = 10_000L;

    /** Candidate: window end, t, auction, bidder, price, extra, member (false: a boundary bid for the window ending at t). */
    static final int C_WEND = 0, C_T = 1, C_AUCTION = 2, C_BIDDER = 3, C_PRICE = 4, C_EXTRA = 5, C_MEMBER = 6;
    static final RowType CAND = Plumbing.row(
        new String[] {"wend", "t", "auction", "bidder", "price", "extra", "member"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(),
            Plumbing.varchar(), new BooleanType()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> cands = events.flatMap(new PreFilter())
            .returns(InternalTypeInfo.of(CAND)).name("q7-prefilter");
        DataStream<RowData> rows = cands
            .keyBy(r -> r.getLong(C_WEND), Types.LONG)
            .process(new WindowJoin())
            .returns(InternalTypeInfo.of(OUT)).name("q7-window-join");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    static long windowEnd(long t) {
        return t - Math.floorMod(t, SIZE) + SIZE;
    }

    /** Forwards the bids that can be at their window's max. Its table is a performance-only cache. */
    static final class PreFilter extends RichFlatMapFunction<RowData, RowData> {
        private static final int SLOTS = 16;
        private transient long[] slotEnd;
        private transient long[] slotMax;

        @Override
        public void open(OpenContext ctx) {
            slotEnd = new long[SLOTS];
            slotMax = new long[SLOTS];
            java.util.Arrays.fill(slotEnd, Long.MIN_VALUE);
        }

        /** Returns true if price is at least the cached local max of window wend, updating it. */
        private boolean atLeastMax(long wend, long price, boolean update) {
            int s = (int) Math.floorMod(wend / SIZE, (long) SLOTS);
            if (slotEnd[s] != wend) {
                if (update) {
                    slotEnd[s] = wend;
                    slotMax[s] = price;
                }
                return true;
            }
            if (price < slotMax[s]) {
                return false;
            }
            if (update) {
                slotMax[s] = price;
            }
            return true;
        }

        @Override
        public void flatMap(RowData e, Collector<RowData> out) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            if (b.isNullAt(Plumbing.B_PRICE) || b.isNullAt(Plumbing.B_DATE_TIME)) {
                return; // a null price joins nothing and does not change MAX
            }
            long price = b.getLong(Plumbing.B_PRICE);
            long t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            long wend = windowEnd(t);
            if (atLeastMax(wend, price, true)) {
                out.collect(cand(b, wend, t, price, true));
            }
            if (Math.floorMod(t, SIZE) == 0 && atLeastMax(t, price, false)) {
                out.collect(cand(b, t, t, price, false));
            }
        }

        private static GenericRowData cand(RowData b, long wend, long t, long price, boolean member) {
            GenericRowData c = new GenericRowData(7);
            c.setField(C_WEND, wend);
            c.setField(C_T, t);
            c.setField(C_AUCTION, b.isNullAt(Plumbing.B_AUCTION) ? null : b.getLong(Plumbing.B_AUCTION));
            c.setField(C_BIDDER, b.isNullAt(Plumbing.B_BIDDER) ? null : b.getLong(Plumbing.B_BIDDER));
            c.setField(C_PRICE, price);
            c.setField(C_EXTRA, b.isNullAt(Plumbing.B_EXTRA) ? null
                : StringData.fromBytes(b.getString(Plumbing.B_EXTRA).toBytes()));
            c.setField(C_MEMBER, member);
            return c;
        }
    }

    /** Per window end: MAX(price) of its members and the candidates at or above it; fires at the window end. */
    static final class WindowJoin extends KeyedProcessFunction<Long, RowData, RowData> {
        private transient ValueState<Long> max;
        private transient ListState<RowData> cands;
        private transient ValueState<Boolean> fired;

        @Override
        public void open(OpenContext ctx) {
            fired = getRuntimeContext().getState(new ValueStateDescriptor<>("fired", Types.BOOLEAN));
            max = getRuntimeContext().getState(new ValueStateDescriptor<>("max", Types.LONG));
            cands = getRuntimeContext().getListState(new ListStateDescriptor<>("cands", InternalTypeInfo.of(CAND)));
        }

        @Override
        public void processElement(RowData c, Context ctx, Collector<RowData> out) throws Exception {
            long t = c.getLong(C_T);
            long wm = ctx.timerService().currentWatermark();
            long price = c.getLong(C_PRICE);
            long wend = c.getLong(C_WEND);
            Long m = max.value();
            boolean member = c.getBoolean(C_MEMBER);
            if (fired.value() != null) {
                // the window's MAX has fired (as Flink's, at wend - 1): a late member is dropped from the window but,
                // like a boundary bid dated wend, still joins its result
                if (m != null && price == m) {
                    emit(c, m, out);
                }
                return;
            }
            if (m == null && cands.get().iterator().hasNext() == false && wm >= wend - 1) {
                if (wm >= wend) {
                    // the window may have been retired: its result is gone, so this bid cannot be joined exactly
                    throw new IllegalStateException("guard: bids_on_time: bid at " + t + " (price " + price
                        + ", window end " + wend + ") at or behind the watermark " + wm + " of a retired window");
                }
                return; // the window fired empty: no result to join, and Flink's window drops the late bid
            }
            if (m == null) {
                ctx.timerService().registerEventTimeTimer(wend - 1);
                ctx.timerService().registerEventTimeTimer(wend);
                if (member) {
                    max.update(price);
                }
            } else if (member && price > m) {
                max.update(price);
                List<RowData> keep = new ArrayList<>();
                for (RowData x : cands.get()) {
                    if (x.getLong(C_PRICE) >= price) {
                        keep.add(x);
                    }
                }
                cands.update(keep);
            } else if (price < m) {
                return;
            }
            cands.add(c);
        }

        private static void emit(RowData x, long m, Collector<RowData> out) {
            GenericRowData r = new GenericRowData(5);
            r.setField(0, x.isNullAt(C_AUCTION) ? null : x.getLong(C_AUCTION));
            r.setField(1, m);                                              // column bidder: the price
            r.setField(2, x.isNullAt(C_BIDDER) ? null : x.getLong(C_BIDDER)); // column price: the bidder
            r.setField(3, TimestampData.fromEpochMillis(x.getLong(C_T)));
            r.setField(4, x.isNullAt(C_EXTRA) ? null : x.getString(C_EXTRA));
            out.collect(r);
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> out) throws Exception {
            if (ts == ctx.getCurrentKey() - 1) {
                // the window's MAX fires: join it with the candidates at that price, then keep only the max
                Long m = max.value();
                if (m != null) {
                    for (RowData x : cands.get()) {
                        if (x.getLong(C_PRICE) == m) {
                            emit(x, m, out);
                        }
                    }
                }
                cands.clear();
                fired.update(true);
                return;
            }
            // watermark passed wend: no boundary bid can still arrive (bids_on_time); retire the window
            max.clear();
            cands.clear();
            fired.clear();
        }
    }
}
