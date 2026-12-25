// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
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

    // key: bidder, auction (passed to the sink in main)

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<BidRec> bids = events
            .transform("bids", org.apache.flink.api.common.typeinfo.TypeInformation.of(BidRec.class), new Coalesce());
        DataStream<RowData> rows = bids
            .keyBy(r -> BidRec.key(r.bidder, r.auction), org.apache.flink.api.common.typeinfo.Types.LONG)
            .transform("dedup", org.apache.flink.table.runtime.typeutils.InternalTypeInfo.of(OUT), new Dedup());

        Plumbing.sink(rows, OUT, new String[] {"bidder", "auction"}, a);
        env.execute(a.get("job-name"));
    }
}
