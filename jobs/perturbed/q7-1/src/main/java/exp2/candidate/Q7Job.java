// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Map;

/**
 * Nexmark q7 (see q7.sql).
 *
 * <p>events -> prefilter (chained to the source: bids only, drops a bid that is below this subtask's running max of
 * its window, which can never be its window's max) -> two consumers of the filtered bids: Flink's own 10 s tumbling
 * event-time window (MAX(price), one row per window) and the join, keyed by price, which pairs each window row with
 * the bids of its price in [wend - 10 s, wend] ({@link Q7Join}).
 */
public final class Q7Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3), Plumbing.varchar()});

    /** Append-only output: no key (a method, not a static array, which the code scan counts as mutable). */
    static String[] KEY() {
        return new String[0];
    }

    static final long W = 10_000L;
    /** Flink tuples cannot hold null: sentinels for a null auction/bidder and a null extra. */
    static final long NULL_LONG = Long.MIN_VALUE;
    static final String NULL_STR = "\u0000null";

    /** Bid: auction, bidder, price, t, extra. */
    static final TypeInformation<Tuple5<Long, Long, Long, Long, String>> BID =
        TypeInformation.of(new TypeHint<Tuple5<Long, Long, Long, Long, String>>() {});
    /** Window row: maxprice, wend. */
    static final TypeInformation<Tuple2<Long, Long>> ROW = TypeInformation.of(new TypeHint<Tuple2<Long, Long>>() {});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<Tuple5<Long, Long, Long, Long, String>> bids =
            events.process(new Prefilter()).returns(BID).name("bid-prefilter");

        DataStream<Tuple2<Long, Long>> winRows = bids
            .map(b -> b.f2).returns(Types.LONG).name("price")
            .keyBy(p -> 0, Types.INT)
            .window(TumblingEventTimeWindows.of(Duration.ofMillis(W)))
            .reduce((ReduceFunction<Long>) Math::max, new WindowEnd(), ROW)
            .name("window-max");

        DataStream<RowData> rows = bids.connect(winRows)
            .keyBy(b -> b.f2, r -> r.f0, Types.LONG)
            .transform("join", InternalTypeInfo.of(OUT), new Q7Join());

        Plumbing.sink(rows, OUT, KEY(), a);
        env.execute(a.get("job-name"));
    }

    static final class WindowEnd extends ProcessWindowFunction<Long, Tuple2<Long, Long>, Integer, TimeWindow> {
        @Override
        public void process(Integer key, Context ctx, Iterable<Long> maxes, Collector<Tuple2<Long, Long>> out) {
            for (Long m : maxes) {
                out.collect(Tuple2.of(m, ctx.window().getEnd()));
            }
        }
    }

    /**
     * Keeps bids only, projected. Performance-only filter, exact: a bid that is on time here (t > this operator's
     * watermark, so also on time at the window operator, whose watermark is at most this one) raises this subtask's
     * running max m(w) of its window; a later on-time bid of the same window with price < m(w) is below the window's
     * MAX and cannot match its row. Bids on a window boundary (they can also match the previous window) and bids at or
     * behind the watermark are always forwarded. No state: after a restore m is empty, which only forwards more.
     */
    static final class Prefilter extends ProcessFunction<RowData, Tuple5<Long, Long, Long, Long, String>> {
        private transient long[] slotW;
        private transient long[] slotMax;

        @Override
        public void processElement(RowData e, Context ctx, Collector<Tuple5<Long, Long, Long, Long, String>> out) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            if (b.isNullAt(Plumbing.B_PRICE) || b.isNullAt(Plumbing.B_DATE_TIME)) {
                return; // a null price never matches and MAX ignores it; a null time is in no window
            }
            long p = b.getLong(Plumbing.B_PRICE);
            long t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            long wm = ctx.timerService().currentWatermark();
            if (t > wm) {
                if (slotW == null) {
                    slotW = new long[8];
                    slotMax = new long[8];
                    java.util.Arrays.fill(slotW, Long.MIN_VALUE);
                }
                long w = Math.floorDiv(t, W) * W;
                int free = -1;
                int i = 0;
                for (; i < slotW.length; i++) {
                    if (slotW[i] == w) {
                        break;
                    }
                    if (free < 0 && (slotW[i] == Long.MIN_VALUE || slotW[i] + W - 1 <= wm)) {
                        free = i;
                    }
                }
                if (i < slotW.length) {
                    if (p < slotMax[i] && t != w) {
                        return;
                    }
                    if (p > slotMax[i]) {
                        slotMax[i] = p;
                    }
                } else if (free >= 0) {
                    slotW[free] = w;
                    slotMax[free] = p;
                }
            }
            String extra = b.isNullAt(Plumbing.B_EXTRA) ? NULL_STR : b.getString(Plumbing.B_EXTRA).toString();
            out.collect(Tuple5.of(
                b.isNullAt(Plumbing.B_AUCTION) ? NULL_LONG : b.getLong(Plumbing.B_AUCTION),
                b.isNullAt(Plumbing.B_BIDDER) ? NULL_LONG : b.getLong(Plumbing.B_BIDDER),
                p, t, extra));
        }
    }
}
