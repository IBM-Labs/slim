// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q20 (bids joined with their auction, for auctions in category 10), see q20.sql. The
 * plumbing (source, decoding, sink) is fixed in {@link Plumbing}; everything between
 * {@code events} and {@code sink} is yours to change.
 *
 * <p>This starting version is an unbounded inner join keyed by auction id, as stock Flink
 * plans it, with Flink-managed keyed state: per auction, the auction row (once arrived) and
 * every bid seen for it. Each arriving event emits the new joined rows it completes; rows whose
 * auction is not in category 10 are filtered at the end.
 *
 * <p>Output: append-only stream, columns as in q20.sql.
 */
public final class Q20Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "bid_dateTime", "bid_extra", "itemName",
            "description", "initialBid", "reserve", "auction_dateTime", "expires", "seller", "category", "auction_extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(),
            new TimestampType(3), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType(),
            new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType(),
            Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();   // ablation: the object-reuse step

        DataStream<RowData> rows = Plumbing.events(env, a)
            .filter(e -> e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PERSON)
            .name("auctions-and-bids")
            .keyBy(Q20Job::auctionId)
            .process(new Join())
            .returns(InternalTypeInfo.of(OUT))
            .name("join");

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    static long auctionId(RowData e) {
        return e.getInt(Plumbing.EVENT_TYPE) == Plumbing.AUCTION
            ? e.getRow(Plumbing.AUCTION_ROW, 10).getLong(Plumbing.A_ID)
            : e.getRow(Plumbing.BID_ROW, 7).getLong(Plumbing.B_AUCTION);
    }

    /** Keyed by auction id. */
    static final class Join extends KeyedProcessFunction<Long, RowData, RowData> {
        private transient ValueState<RowData> auction;
        private transient ListState<RowData> bids;

        @Override
        public void open(OpenContext ctx) {
            auction = getRuntimeContext().getState(new ValueStateDescriptor<>("auction",
                InternalTypeInfo.of(Plumbing.AUCTION_TYPE)));
            bids = getRuntimeContext().getListState(new ListStateDescriptor<>("bids", InternalTypeInfo.of(Plumbing.BID_TYPE)));
        }

        @Override
        public void processElement(RowData e, Context ctx, Collector<RowData> out) throws Exception {
            if (e.getInt(Plumbing.EVENT_TYPE) == Plumbing.AUCTION) {
                RowData a = Rows.copy(e.getRow(Plumbing.AUCTION_ROW, 10), Plumbing.AUCTION_TYPE);
                auction.update(a);
                if (a.getLong(Plumbing.A_CATEGORY) == 10) {
                    for (RowData b : bids.get()) {
                        out.collect(join(b, a));
                    }
                }
            } else {
                RowData b = Rows.copy(e.getRow(Plumbing.BID_ROW, 7), Plumbing.BID_TYPE);
                bids.add(b);
                RowData a = auction.value();
                if (a != null && a.getLong(Plumbing.A_CATEGORY) == 10) {
                    out.collect(join(b, a));
                }
            }
        }

        private static RowData join(RowData b, RowData a) {
            return GenericRowData.of(
                b.getLong(Plumbing.B_AUCTION), b.getLong(Plumbing.B_BIDDER), b.getLong(Plumbing.B_PRICE),
                b.getString(Plumbing.B_CHANNEL), b.getString(Plumbing.B_URL), b.getTimestamp(Plumbing.B_DATE_TIME, 3),
                b.getString(Plumbing.B_EXTRA),
                a.getString(Plumbing.A_ITEM_NAME), a.getString(Plumbing.A_DESCRIPTION), a.getLong(Plumbing.A_INITIAL_BID),
                a.getLong(Plumbing.A_RESERVE), a.getTimestamp(Plumbing.A_DATE_TIME, 3), a.getTimestamp(Plumbing.A_EXPIRES, 3),
                a.getLong(Plumbing.A_SELLER), a.getLong(Plumbing.A_CATEGORY), a.getString(Plumbing.A_EXTRA));
        }
    }
}
