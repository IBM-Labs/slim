// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q18 (see q18.sql): last bid per (bidder, auction) by dateTime, ties go to the later
 * arrival (Flink's rowtime keep-last-row deduplicate). Plain DataStream translation: bids are
 * projected, keyed by (bidder, auction) and deduplicated with a managed ValueState holding the
 * latest bid row. Output: upsert stream keyed by bidder, auction.
 */
public final class Q18Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar()});

    static final String[] KEY = {"bidder", "auction"};

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();   // ablation: the object-reuse step
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events
            .flatMap(new BidsOnly()).returns(InternalTypeInfo.of(OUT)).name("bids")
            .keyBy(new PairKey())
            .process(new Dedup()).returns(InternalTypeInfo.of(OUT)).name("q18-dedup");

        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }

    /** Keeps bids only; the bid row already has the output layout. */
    static final class BidsOnly implements FlatMapFunction<RowData, RowData> {
        @Override
        public void flatMap(RowData r, Collector<RowData> out) {
            if (r.getInt(Plumbing.EVENT_TYPE) == Plumbing.BID) {
                out.collect(r.getRow(Plumbing.BID_ROW, 7));
            }
        }
    }

    /** Key (bidder, auction). */
    static final class PairKey implements KeySelector<RowData, Tuple2<Long, Long>> {
        @Override
        public Tuple2<Long, Long> getKey(RowData r) {
            return Tuple2.of(r.getLong(Plumbing.B_BIDDER), r.getLong(Plumbing.B_AUCTION));
        }
    }

    /** Keeps the latest bid row per key; a bid with dateTime >= the held one wins and is emitted. */
    static final class Dedup extends KeyedProcessFunction<Tuple2<Long, Long>, RowData, RowData> {
        private transient ValueState<RowData> last;

        @Override
        public void open(OpenContext ctx) {
            last = getRuntimeContext().getState(new ValueStateDescriptor<>("last", InternalTypeInfo.of(OUT)));
        }

        @Override
        public void processElement(RowData r, Context ctx, Collector<RowData> out) throws Exception {
            RowData prev = last.value();
            if (prev == null || Rows.millis(r, Plumbing.B_DATE_TIME) >= Rows.millis(prev, Plumbing.B_DATE_TIME)) {
                last.update(r);
                out.collect(r);
            }
        }
    }
}
