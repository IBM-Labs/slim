package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.time.LocalDate;
import java.util.Map;

/**
 * Nexmark q17 (auction statistics per day), see q17.sql. The plumbing (source, decoding, sink) is
 * fixed in {@link Plumbing}; everything between {@code events} and {@code sink} is yours to
 * change.
 *
 * <p>This starting version keys bids by (auction, day) and keeps, in Flink-managed keyed state,
 * the counts per price rank, min, max and sum. It emits an upsert of the group's row about once
 * per second while it changes, and at end of input.
 *
 * <p>Output: upsert stream keyed by (auction, day), columns as in q17.sql. avg_price is the
 * truncated average (Flink's AVG on BIGINT).
 */
public final class Q17Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "day", "total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "min_price",
            "max_price", "avg_price", "sum_price"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), new BigIntType(), new BigIntType(), new BigIntType(),
            new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();

        DataStream<RowData> bids = Plumbing.events(env, a)
            .filter(e -> e.getInt(Plumbing.EVENT_TYPE) == Plumbing.BID)
            .map(e -> e.getRow(Plumbing.BID_ROW, 7))
            .returns(InternalTypeInfo.of(Plumbing.BID_TYPE))
            .name("bids");

        DataStream<RowData> rows = bids
            .keyBy(b -> Tuple2.of(b.getLong(Plumbing.B_AUCTION), day(b)), Types.TUPLE(Types.LONG, Types.STRING))
            .process(new Stats())
            .returns(InternalTypeInfo.of(OUT))
            .name("stats");

        Plumbing.sink(rows, OUT, new String[] {"auction", "day"}, a);
        env.execute(a.get("job-name"));
    }

    /** yyyy-MM-dd of the bid's dateTime. */
    static String day(RowData b) {
        return LocalDate.ofEpochDay(Math.floorDiv(Rows.millis(b, Plumbing.B_DATE_TIME), 86_400_000L)).toString();
    }

    /** Keyed by (auction, day). State: [total, rank1, rank2, rank3, min, max, sum]. */
    static final class Stats extends KeyedProcessFunction<Tuple2<Long, String>, RowData, RowData> {
        private transient ValueState<long[]> acc;
        private transient ValueState<Boolean> dirty;

        @Override
        public void open(OpenContext ctx) {
            acc = getRuntimeContext().getState(new ValueStateDescriptor<>("acc", TypeInformation.of(long[].class)));
            dirty = getRuntimeContext().getState(new ValueStateDescriptor<>("dirty", Types.BOOLEAN));
        }

        @Override
        public void processElement(RowData b, Context ctx, Collector<RowData> out) throws Exception {
            long[] v = acc.value();
            if (v == null) {
                v = new long[] {0, 0, 0, 0, Long.MAX_VALUE, Long.MIN_VALUE, 0};
                ctx.timerService().registerEventTimeTimer(Long.MAX_VALUE);
            }
            long p = b.getLong(Plumbing.B_PRICE);
            int rank = p < 10_000 ? 1 : p < 1_000_000 ? 2 : 3;
            v[0]++;
            v[rank]++;
            v[4] = Math.min(v[4], p);
            v[5] = Math.max(v[5], p);
            v[6] += p;
            acc.update(v);
            if (!Boolean.TRUE.equals(dirty.value())) {
                dirty.update(true);
                long now = ctx.timerService().currentProcessingTime();
                ctx.timerService().registerProcessingTimeTimer((now / 1000 + 1) * 1000);
            }
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> out) throws Exception {
            if (!Boolean.TRUE.equals(dirty.value())) {
                return;
            }
            long[] v = acc.value();
            Tuple2<Long, String> k = ctx.getCurrentKey();
            out.collect(GenericRowData.of(k.f0, StringData.fromString(k.f1), v[0], v[1], v[2], v[3], v[4], v[5],
                v[6] / v[0], v[6]));
            dirty.update(false);
        }
    }
}
