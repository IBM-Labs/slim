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

import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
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

    // KEY: none (append-only output), passed to the sink as an empty array.

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();
        TupleTypeInfo<Tuple3<Long, Long, Integer>> partialType =
            new TupleTypeInfo<>(BasicTypeInfo.LONG_TYPE_INFO, BasicTypeInfo.LONG_TYPE_INFO, BasicTypeInfo.INT_TYPE_INFO);
        TupleTypeInfo<Tuple3<Long, Long, Long>> localType =
            new TupleTypeInfo<>(BasicTypeInfo.LONG_TYPE_INFO, BasicTypeInfo.LONG_TYPE_INFO, BasicTypeInfo.LONG_TYPE_INFO);
        DataStream<Tuple3<Long, Long, Integer>> partials =
            events.transform("bid-slice-preagg", partialType, new PreAgg());
        DataStream<Tuple3<Long, Long, Long>> local = partials
            .keyBy(t -> t.f0, BasicTypeInfo.LONG_TYPE_INFO)
            .transform("auction-slice-counts", localType, new SliceCounts());
        DataStream<RowData> rows = local
            .keyBy(t -> t.f0, BasicTypeInfo.LONG_TYPE_INFO)
            .process(new WindowMax())
            .returns(InternalTypeInfo.of(OUT))
            .name("window-max");

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }
}
