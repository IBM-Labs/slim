// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q4 (average closing price per category), see q4.sql. The plumbing (source, decoding,
 * sink) is fixed in {@link Plumbing}; everything between {@code events} and {@code sink} is yours
 * to change.
 *
 * <p>This starting version is a direct translation with Flink-managed keyed state:
 * <ol>
 *   <li>{@link MaxPerAuction}, keyed by auction id: keeps the auction's time range and category,
 *       bids that arrived before the auction, and the current max qualifying price. When the max
 *       changes it emits (category, old max, new max), with old max = {@link #NONE} for the first.
 *   <li>{@link AvgPerCategory}, keyed by category: keeps sum and count of the per-auction maxima,
 *       applies each change as a retraction plus an addition, and emits an upsert of
 *       (category, sum / count) about once per second while it changes, and at end of input.
 * </ol>
 *
 * <p>Output: upsert stream keyed by {@code category}, columns {@code category, final} (BIGINT,
 * the truncated average, as Flink's AVG on BIGINT).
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
        env.getConfig().enableObjectReuse();   // ablation: the object-reuse step

        DataStream<RowData> events = Plumbing.events(env, a)
            .filter(e -> e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PERSON)
            .name("auctions-and-bids");

        DataStream<Tuple3<Long, Long, Long>> changes = events
            .keyBy(Q4Job::auctionId)
            .process(new MaxPerAuction())
            .returns(CHANGE)
            .name("max-per-auction");

        DataStream<RowData> rows = changes
            .keyBy(t -> t.f0)
            .process(new AvgPerCategory())
            .returns(InternalTypeInfo.of(OUT))
            .name("avg-per-category");

        Plumbing.sink(rows, OUT, new String[] {"category"}, a);
        env.execute(a.get("job-name"));
    }

    static long auctionId(RowData e) {
        return e.getInt(Plumbing.EVENT_TYPE) == Plumbing.AUCTION
            ? e.getRow(Plumbing.AUCTION_ROW, 10).getLong(Plumbing.A_ID)
            : e.getRow(Plumbing.BID_ROW, 7).getLong(Plumbing.B_AUCTION);
    }

    /** Keyed by auction id. Emits (category, previous max or NONE, new max). */
    static final class MaxPerAuction extends KeyedProcessFunction<Long, RowData, Tuple3<Long, Long, Long>> {
        /** [start millis, expires millis, category] once the auction has arrived. */
        private transient ValueState<long[]> auction;
        private transient ValueState<Long> max;
        /** (bid millis, price) of bids that arrived before their auction. */
        private transient ListState<long[]> early;

        @Override
        public void open(OpenContext ctx) {
            auction = getRuntimeContext().getState(new ValueStateDescriptor<>("auction", TypeInformation.of(long[].class)));
            max = getRuntimeContext().getState(new ValueStateDescriptor<>("max", Types.LONG));
            early = getRuntimeContext().getListState(new ListStateDescriptor<>("early", TypeInformation.of(long[].class)));
        }

        @Override
        public void processElement(RowData e, Context ctx, Collector<Tuple3<Long, Long, Long>> out) throws Exception {
            if (e.getInt(Plumbing.EVENT_TYPE) == Plumbing.AUCTION) {
                RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                long[] info = {Rows.millis(a, Plumbing.A_DATE_TIME), Rows.millis(a, Plumbing.A_EXPIRES),
                    a.getLong(Plumbing.A_CATEGORY)};
                auction.update(info);
                Long before = max.value();
                for (long[] b : early.get()) {
                    offer(info, b[0], b[1]);
                }
                early.clear();
                Long after = max.value();
                if (after != null && !after.equals(before)) {
                    out.collect(Tuple3.of(info[2], before == null ? NONE : before, after));
                }
            } else {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                long t = Rows.millis(b, Plumbing.B_DATE_TIME), p = b.getLong(Plumbing.B_PRICE);
                long[] info = auction.value();
                if (info == null) {
                    early.add(new long[] {t, p});
                    return;
                }
                Long before = max.value();
                if (offer(info, t, p)) {
                    out.collect(Tuple3.of(info[2], before == null ? NONE : before, p));
                }
            }
        }

        private boolean offer(long[] info, long t, long p) throws Exception {
            if (t < info[0] || t > info[1]) {
                return false;
            }
            Long cur = max.value();
            if (cur != null && p <= cur) {
                return false;
            }
            max.update(p);
            return true;
        }
    }

    /** Keyed by category: sum and count of per-auction maxima. */
    static final class AvgPerCategory extends KeyedProcessFunction<Long, Tuple3<Long, Long, Long>, RowData> {
        private transient ValueState<long[]> sumCount;
        private transient ValueState<Boolean> dirty;

        @Override
        public void open(OpenContext ctx) {
            sumCount = getRuntimeContext().getState(new ValueStateDescriptor<>("sumCount", TypeInformation.of(long[].class)));
            dirty = getRuntimeContext().getState(new ValueStateDescriptor<>("dirty", Types.BOOLEAN));
        }

        @Override
        public void processElement(Tuple3<Long, Long, Long> c, Context ctx, Collector<RowData> out) throws Exception {
            long[] sc = sumCount.value();
            if (sc == null) {
                sc = new long[2];
                ctx.timerService().registerEventTimeTimer(Long.MAX_VALUE);
            }
            if (c.f1 != NONE) {
                sc[0] -= c.f1;
            } else {
                sc[1]++;
            }
            sc[0] += c.f2;
            sumCount.update(sc);
            dirty.update(true);
            long now = ctx.timerService().currentProcessingTime();
            ctx.timerService().registerProcessingTimeTimer((now / 1000 + 1) * 1000);
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> out) throws Exception {
            if (Boolean.TRUE.equals(dirty.value())) {
                long[] sc = sumCount.value();
                out.collect(GenericRowData.of(ctx.getCurrentKey(), sc[0] / sc[1]));
                dirty.update(false);
            }
        }
    }
}
