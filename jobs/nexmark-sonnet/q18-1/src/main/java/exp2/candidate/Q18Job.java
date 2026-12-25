// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

import java.util.Map;

/**
 * Nexmark q18 (see q18.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: upsert stream keyed by bidder, auction (the last value per key is the result),
 * columns as in q18.sql.
 */
public final class Q18Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar()});


    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();
        // Pre-filter chained to the source: bids only, last row per (bidder, auction) among a buffer's records.
        DataStream<RowData> bids = events
            .transform("bid-combiner", InternalTypeInfo.of(Plumbing.BID_TYPE), new BidCombiner())
            .name("bid-combiner");
        DataStream<RowData> rows = bids
            .keyBy(new BidKey(), Types.LONG)
            .transform("dedup-last", InternalTypeInfo.of(Plumbing.BID_TYPE), new DedupLast())
            .name("dedup-last");

        Plumbing.sink(rows, OUT, new String[] {"bidder", "auction"}, a);
        env.execute(a.get("job-name"));
    }

    /** Routing key of a bid: a pure function of (bidder, auction). */
    public static final class BidKey implements KeySelector<RowData, Long> {
        @Override
        public Long getKey(RowData r) {
            return r.getLong(Plumbing.B_BIDDER) * 0x9E3779B97F4A7C15L + r.getLong(Plumbing.B_AUCTION);
        }
    }
}
