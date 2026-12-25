// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import java.util.Map;

/**
 * Nexmark q12 (see q12.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: append-only stream (the multiset of rows is the result),
 * columns as in q12.sql.
 */
public final class Q12Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"bidder", "bid_count", "starttime", "endtime"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new TimestampType(3), new TimestampType(3)});

    /** The output key (none: append-only); a method, not a static array field, so nothing static is mutable. */
    static String[] key() {
        return new String[0];
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();
        DataStream<RowData> rows = events
            .transform("bids-preagg", Types.TUPLE(Types.LONG, Types.LONG, Types.LONG), new PreAgg())
            .keyBy(new KeySelector<Tuple3<Long, Long, Long>, Long>() {
                @Override
                public Long getKey(Tuple3<Long, Long, Long> t) {
                    return t.f0;
                }
            })
            .transform("window_agg", InternalTypeInfo.of(OUT), new WindowAgg());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }
}
