// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

import java.util.Map;

/**
 * YSB y1 (see y1.sql). The plumbing (source, decoding, sink, the campaigns table) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: append-only, one row per campaign and 10-s window (window_end as Flink's TIMESTAMP(3) in
 * UTC), columns as in y1.sql.
 */
public final class Y1Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"campaign_id", "window_end", "cnt"},
        new LogicalType[] {Plumbing.varchar(), new TimestampType(3), new BigIntType()});

    static String[] key() {
        return new String[] {};
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();
        TypeInformation<Tuple3<String, Long, Long>> partial = Types.TUPLE(Types.STRING, Types.LONG, Types.LONG);
        DataStream<RowData> rows = events
            .transform("views-preagg", partial, new PreAgg(a))
            .keyBy(p -> p.f0, Types.STRING)
            .transform("window-count", InternalTypeInfo.of(OUT), new WindowCount());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }
}
