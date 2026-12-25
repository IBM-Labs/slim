// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.util.Collector;

/**
 * Nexmark q19 (see q19.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: upsert stream keyed by auction, rank_number (the last value per key is the result),
 * columns as in q19.sql.
 */
public final class Q19Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra", "rank_number"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar(), new BigIntType()});

    static final String[] KEY = {"auction", "rank_number"};

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();   // ablation: the object-reuse step
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> bids = events
            .flatMap((RowData e, Collector<RowData> out) -> {
                if (e.getInt(Plumbing.EVENT_TYPE) == Plumbing.BID) {
                    out.collect(e.getRow(Plumbing.BID_ROW, 7));
                }
            })
            .returns(InternalTypeInfo.of(Plumbing.BID_TYPE)).name("bids");
        DataStream<RowData> rows = bids.keyBy(new AuctionKey())
            .process(new TopN()).returns(InternalTypeInfo.of(OUT)).name("top10");

        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }

    static final int TOP = 10;

    static final class AuctionKey implements KeySelector<RowData, Long> {
        @Override
        public Long getKey(RowData r) {
            return r.getLong(Plumbing.B_AUCTION);
        }
    }

    /**
     * Keyed by auction. Keeps every bid of the auction (arrival order) in managed ListState; on
     * each bid, ranks all bids by price (descending, ties by arrival) and re-emits the ranks from
     * the new bid's rank down to the last of the top 10.
     */
    static final class TopN extends KeyedProcessFunction<Long, RowData, RowData> {
        private transient ListState<RowData> bids;

        @Override
        public void open(OpenContext ctx) {
            bids = getRuntimeContext().getListState(
                new ListStateDescriptor<>("bids", InternalTypeInfo.of(Plumbing.BID_TYPE)));
        }

        @Override
        public void processElement(RowData bid, Context ctx, Collector<RowData> out) throws Exception {
            long price = bid.getLong(Plumbing.B_PRICE);
            List<RowData> all = new ArrayList<>();
            int rank = 0;
            for (RowData b : bids.get()) {
                all.add(b);
                if (b.getLong(Plumbing.B_PRICE) >= price) {
                    rank++;
                }
            }
            bids.add(bid);
            all.add(bid);
            // Stable sort: equal prices keep arrival order, so the new (last) bid ranks after them.
            all.sort((x, y) -> Long.compare(y.getLong(Plumbing.B_PRICE), x.getLong(Plumbing.B_PRICE)));
            if (rank >= TOP) {
                return;
            }
            int end = Math.min(TOP, all.size());
            for (int i = rank; i < end; i++) {
                RowData b = all.get(i);
                GenericRowData r = new GenericRowData(8);
                for (int f = 0; f < 7; f++) {
                    r.setField(f, Rows.get(b, Plumbing.BID_TYPE, f));
                }
                r.setField(7, (long) (i + 1));
                out.collect(r);
            }
        }
    }
}
