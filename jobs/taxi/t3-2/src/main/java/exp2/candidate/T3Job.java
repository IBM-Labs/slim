// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.util.Map;

/**
 * Trace t3 (see t3.sql): source -> projection and pre-join to {@link Ev} (chained, {@link PreJoin}) -> {@link JoinOp} keyed by trip >> 6 ->
 * {@link AggOp} keyed by (pu_zone, day). Output: upsert stream keyed by (pu_zone, day).
 */
public final class T3Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"pu_zone", "day", "do_zones"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), new BigIntType()});

    /** The output key (a fresh array: no static mutable field). */
    static String[] key() {
        return new String[] {"pu_zone", "day"};
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<Ev> ev = events.transform("prejoin", TypeExtractor.getForClass(Ev.class), new PreJoin());
        DataStream<Jo> joined = ev.keyBy(e -> e.trip >> 6, org.apache.flink.api.common.typeinfo.Types.LONG)
            .transform("join", TypeExtractor.getForClass(Jo.class), new JoinOp());
        DataStream<RowData> rows = joined.keyBy(Jo::groupKey, org.apache.flink.api.common.typeinfo.Types.LONG)
            .transform("agg", InternalTypeInfo.of(OUT), new AggOp());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }
}
