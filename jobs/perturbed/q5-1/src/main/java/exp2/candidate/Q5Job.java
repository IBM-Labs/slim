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

import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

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

    /** The output key (empty: append-only); a method, not a static array, so that nothing static is mutable. */
    static String[] key() {
        return new String[] {};
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();
        TypeInformation<Tuple3<Long, Long, Integer>> sliceType =
            Types.TUPLE(Types.LONG, Types.LONG, Types.INT);
        TypeInformation<Tuple3<Long, Long, long[]>> partialType =
            Types.TUPLE(Types.LONG, Types.LONG, PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO);
        DataStream<RowData> rows = events
            .transform("bids-preagg", sliceType, new PreAgg())
            .keyBy(new KeySelector<Tuple3<Long, Long, Integer>, Long>() {
                @Override
                public Long getKey(Tuple3<Long, Long, Integer> t) {
                    return t.f0;
                }
            })
            .transform("auction-bids", partialType, new AuctionBids())
            .keyBy(new KeySelector<Tuple3<Long, Long, long[]>, Long>() {
                @Override
                public Long getKey(Tuple3<Long, Long, long[]> t) {
                    return t.f0;
                }
            })
            .process(new HotItems(partialType))
            .returns(InternalTypeInfo.of(OUT))
            .name("hot-items");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }
}
