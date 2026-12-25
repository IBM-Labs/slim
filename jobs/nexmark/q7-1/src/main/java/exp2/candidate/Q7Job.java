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
 * Nexmark q7 (see q7.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: append-only stream (the multiset of rows is the result),
 * columns as in q7.sql.
 */
public final class Q7Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3), Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        final String[] KEY = {}; // append-only output: no key (a local, not a static mutable array)
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();
        DataStream<RowData> rows = events
            .transform("q7-prefilter", org.apache.flink.api.common.typeinfo.TypeInformation.of(Cand.class), new PreAgg())
            .keyBy(c -> c.wend, org.apache.flink.api.common.typeinfo.Types.LONG)
            .transform("q7-merge", org.apache.flink.table.runtime.typeutils.InternalTypeInfo.of(OUT), new MergeOp());

        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }
}
