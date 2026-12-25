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

import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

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

    static String[] key() {
        return new String[] {"bidder", "auction"};
    }

    /** Routing key only: the operator's tables are keyed by the exact (bidder, auction). */
    static long keyOf(long bidder, long auction) {
        return bidder * 0x9E3779B97F4A7C15L + auction;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();
        DataStream<RowData> rows = events
            .filter(r -> r.getInt(Plumbing.EVENT_TYPE) == Plumbing.BID)
            .map(r -> r.getRow(Plumbing.BID_ROW, 7))
            .returns(InternalTypeInfo.of(Plumbing.BID_TYPE))
            .transform("pre-dedup", InternalTypeInfo.of(Plumbing.BID_TYPE), new PreDedup())
            .keyBy(r -> keyOf(r.getLong(Plumbing.B_BIDDER), r.getLong(Plumbing.B_AUCTION)), Types.LONG)
            .transform("dedup", InternalTypeInfo.of(Plumbing.BID_TYPE), new DedupOperator());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }
}
