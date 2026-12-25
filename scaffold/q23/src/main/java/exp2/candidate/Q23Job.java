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
 * Nexmark q23 (bids joined with their bidder and with the auctions that bidder sells), see
 * q23.sql. The plumbing (source, decoding, sink) is fixed in {@link Plumbing}; everything between
 * {@code events} and {@code sink} is yours to change.
 *
 * <p>The SQL is two unbounded inner joins, B.bidder = P.id and A.seller = B.bidder, so every
 * output row is a (bid, person, auction) triple with one person id. This starting version keys
 * everything by that person id and keeps, in Flink-managed keyed state, the person, all bids by
 * them and all auctions sold by them. Each arriving event emits the new triples it completes.
 *
 * <p>Output: append-only stream, columns as in q23.sql.
 */
public final class Q23Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"bidder", "price", "channel", "url", "bid_extra", "person_id", "name", "emailAddress",
            "creditCard", "city", "state", "person_extra", "itemName", "description", "initialBid", "reserve",
            "auction_dateTime", "expires", "seller", "category", "auction_extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(),
            Plumbing.varchar(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(),
            Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(),
            new BigIntType(), new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(),
            new BigIntType(), Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();

        DataStream<RowData> rows = Plumbing.events(env, a)
            .keyBy(Q23Job::personKey)
            .process(new Triples())
            .returns(InternalTypeInfo.of(OUT))
            .name("join");

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    /** The person id an event joins on: person id, bid bidder, or auction seller. */
    static long personKey(RowData e) {
        switch (e.getInt(Plumbing.EVENT_TYPE)) {
            case Plumbing.PERSON:
                return e.getRow(Plumbing.PERSON_ROW, 8).getLong(Plumbing.P_ID);
            case Plumbing.AUCTION:
                return e.getRow(Plumbing.AUCTION_ROW, 10).getLong(Plumbing.A_SELLER);
            default:
                return e.getRow(Plumbing.BID_ROW, 7).getLong(Plumbing.B_BIDDER);
        }
    }

    /** Keyed by person id. */
    static final class Triples extends KeyedProcessFunction<Long, RowData, RowData> {
        private transient ValueState<RowData> person;
        private transient ListState<RowData> bids;
        private transient ListState<RowData> auctions;

        @Override
        public void open(OpenContext ctx) {
            person = getRuntimeContext().getState(new ValueStateDescriptor<>("person", InternalTypeInfo.of(Plumbing.PERSON_TYPE)));
            bids = getRuntimeContext().getListState(new ListStateDescriptor<>("bids", InternalTypeInfo.of(Plumbing.BID_TYPE)));
            auctions = getRuntimeContext().getListState(new ListStateDescriptor<>("auctions",
                InternalTypeInfo.of(Plumbing.AUCTION_TYPE)));
        }

        @Override
        public void processElement(RowData e, Context ctx, Collector<RowData> out) throws Exception {
            switch (e.getInt(Plumbing.EVENT_TYPE)) {
                case Plumbing.PERSON: {
                    RowData p = Rows.copy(e.getRow(Plumbing.PERSON_ROW, 8), Plumbing.PERSON_TYPE);
                    person.update(p);
                    for (RowData b : bids.get()) {
                        for (RowData a : auctions.get()) {
                            out.collect(triple(b, p, a));
                        }
                    }
                    break;
                }
                case Plumbing.AUCTION: {
                    RowData a = Rows.copy(e.getRow(Plumbing.AUCTION_ROW, 10), Plumbing.AUCTION_TYPE);
                    auctions.add(a);
                    RowData p = person.value();
                    if (p != null) {
                        for (RowData b : bids.get()) {
                            out.collect(triple(b, p, a));
                        }
                    }
                    break;
                }
                default: {
                    RowData b = Rows.copy(e.getRow(Plumbing.BID_ROW, 7), Plumbing.BID_TYPE);
                    bids.add(b);
                    RowData p = person.value();
                    if (p != null) {
                        for (RowData a : auctions.get()) {
                            out.collect(triple(b, p, a));
                        }
                    }
                }
            }
        }

        private static RowData triple(RowData b, RowData p, RowData a) {
            return GenericRowData.of(
                b.getLong(Plumbing.B_BIDDER), b.getLong(Plumbing.B_PRICE), b.getString(Plumbing.B_CHANNEL),
                b.getString(Plumbing.B_URL), b.getString(Plumbing.B_EXTRA),
                p.getLong(Plumbing.P_ID), p.getString(Plumbing.P_NAME), p.getString(Plumbing.P_EMAIL),
                p.getString(Plumbing.P_CREDIT_CARD), p.getString(Plumbing.P_CITY), p.getString(Plumbing.P_STATE),
                p.getString(Plumbing.P_EXTRA),
                a.getString(Plumbing.A_ITEM_NAME), a.getString(Plumbing.A_DESCRIPTION), a.getLong(Plumbing.A_INITIAL_BID),
                a.getLong(Plumbing.A_RESERVE), a.getTimestamp(Plumbing.A_DATE_TIME, 3), a.getTimestamp(Plumbing.A_EXPIRES, 3),
                a.getLong(Plumbing.A_SELLER), a.getLong(Plumbing.A_CATEGORY), a.getString(Plumbing.A_EXTRA));
        }
    }
}
