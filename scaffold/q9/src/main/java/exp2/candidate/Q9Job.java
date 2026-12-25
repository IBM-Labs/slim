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
 * Nexmark q9 (winning bid per auction), see q9.sql. The plumbing (source, decoding, sink) is fixed
 * in {@link Plumbing}; everything between {@code events} and {@code sink} is yours to change.
 *
 * <p>This starting version is a direct translation with Flink-managed keyed state, keyed by
 * auction id. Per auction it keeps the auction row (once it has arrived), the bids that arrived
 * before it (Nexmark streams are not strictly ordered across partitions), and the current best
 * qualifying bid. It emits an upsert of the winning row whenever the winner changes.
 *
 * <p>Output: upsert stream keyed by {@code id}, columns as in q9.sql.
 */
public final class Q9Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"id", "itemName", "description", "initialBid", "reserve", "dateTime", "expires", "seller",
            "category", "extra", "auction", "bidder", "price", "bid_dateTime", "bid_extra"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType(),
            new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType(),
            Plumbing.varchar(), new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3),
            Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();

        DataStream<RowData> events = Plumbing.events(env, a)
            .filter(e -> e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PERSON)
            .name("auctions-and-bids");

        DataStream<RowData> rows = events
            .keyBy(Q9Job::auctionId)
            .process(new Winner())
            .returns(InternalTypeInfo.of(OUT))
            .name("winner");

        Plumbing.sink(rows, OUT, new String[] {"id"}, a);
        env.execute(a.get("job-name"));
    }

    static long auctionId(RowData e) {
        return e.getInt(Plumbing.EVENT_TYPE) == Plumbing.AUCTION
            ? e.getRow(Plumbing.AUCTION_ROW, 10).getLong(Plumbing.A_ID)
            : e.getRow(Plumbing.BID_ROW, 7).getLong(Plumbing.B_AUCTION);
    }

    /** Keyed by auction id. */
    static final class Winner extends KeyedProcessFunction<Long, RowData, RowData> {
        private transient ValueState<RowData> auction;
        private transient ValueState<RowData> best;
        private transient ListState<RowData> early;

        @Override
        public void open(OpenContext ctx) {
            auction = getRuntimeContext().getState(new ValueStateDescriptor<>("auction",
                InternalTypeInfo.of(Plumbing.AUCTION_TYPE)));
            best = getRuntimeContext().getState(new ValueStateDescriptor<>("best", InternalTypeInfo.of(Plumbing.BID_TYPE)));
            early = getRuntimeContext().getListState(new ListStateDescriptor<>("early",
                InternalTypeInfo.of(Plumbing.BID_TYPE)));
        }

        @Override
        public void processElement(RowData e, Context ctx, Collector<RowData> out) throws Exception {
            if (e.getInt(Plumbing.EVENT_TYPE) == Plumbing.AUCTION) {
                RowData a = Rows.copy(e.getRow(Plumbing.AUCTION_ROW, 10), Plumbing.AUCTION_TYPE);
                auction.update(a);
                boolean changed = false;
                for (RowData b : early.get()) {
                    changed |= offer(a, b);
                }
                early.clear();
                if (changed) {
                    out.collect(join(a, best.value()));
                }
            } else {
                RowData b = Rows.copy(e.getRow(Plumbing.BID_ROW, 7), Plumbing.BID_TYPE);
                RowData a = auction.value();
                if (a == null) {
                    early.add(b);
                } else if (offer(a, b)) {
                    out.collect(join(a, best.value()));
                }
            }
        }

        /** Makes b the best bid if it qualifies and beats the current best; returns whether it did. */
        private boolean offer(RowData a, RowData b) throws Exception {
            long t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            if (t < a.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond()
                || t > a.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond()) {
                return false;
            }
            RowData cur = best.value();
            if (cur != null) {
                long p = b.getLong(Plumbing.B_PRICE), cp = cur.getLong(Plumbing.B_PRICE);
                long ct = cur.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
                if (p < cp || (p == cp && t >= ct)) {
                    return false;
                }
            }
            best.update(b);
            return true;
        }

        private static RowData join(RowData a, RowData b) {
            GenericRowData r = new GenericRowData(15);
            for (int i = 0; i < 10; i++) {
                r.setField(i, Rows.get(a, Plumbing.AUCTION_TYPE, i));
            }
            r.setField(10, b.getLong(Plumbing.B_AUCTION));
            r.setField(11, b.getLong(Plumbing.B_BIDDER));
            r.setField(12, b.getLong(Plumbing.B_PRICE));
            r.setField(13, b.getTimestamp(Plumbing.B_DATE_TIME, 3));
            r.setField(14, b.isNullAt(Plumbing.B_EXTRA) ? null : b.getString(Plumbing.B_EXTRA));
            return r;
        }
    }
}
