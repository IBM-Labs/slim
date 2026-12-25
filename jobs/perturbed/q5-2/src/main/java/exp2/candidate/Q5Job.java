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

import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

import java.util.Map;

/**
 * Nexmark q5 (see q5.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: append-only stream (the multiset of rows is the result),
 * columns as in q5.sql.
 */
public final class Q5Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "num"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();
        TypeInformation<long[]> la = PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO;
        DataStream<RowData> rows = events
            .transform("bids-preagg", la, new PreAgg())
            .keyBy((KeySelector<long[], Long>) v -> v[0], Types.LONG)
            .transform("slice-count", la, new SliceCount())
            .keyBy((KeySelector<long[], Long>) v -> v[0], Types.LONG)
            .process(new HotMerge(), InternalTypeInfo.of(OUT))
            .name("hot");

        String[] key = {}; // KEY: append-only output, no key fields
        Plumbing.sink(rows, OUT, key, a);
        env.execute(a.get("job-name"));
    }
}
