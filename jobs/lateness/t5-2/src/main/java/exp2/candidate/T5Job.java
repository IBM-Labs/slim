// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.util.Map;

/**
 * Trace t5 (see t5.sql): pickups per (hour, pu_zone), upsert.
 *
 * <p>source -> {@link PreAgg} (chained: keeps pickups, projects to (hour, zone), counts per (hour, zone), flushes on
 * every watermark, before every barrier and at end of input) -> keyBy(hour, zone) -> {@link HourAgg} (heap pages
 * hour -> long[266] count by zone, snapshotted through OwnedState; emits changed counts before every barrier and the
 * final counts when the watermark passes the hour's end, then evicts the hour; guards pickups_in_order).
 */
public final class T5Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"hour", "pu_zone", "pickups"},
        new LogicalType[] {Plumbing.varchar(), new BigIntType(), new BigIntType()});

    /** Sentinel for a null pu_zone. */
    static final long NULL_ZONE = Long.MIN_VALUE;
    static final long HOUR_MS = 3_600_000L;
    /** Dense zone range 0..DENSE-1; other zones go to a hash-map fallback. */
    static final int DENSE = 266;

    static final TypeInformation<Tuple3<Long, Long, Long>> PARTIAL = Types.TUPLE(Types.LONG, Types.LONG, Types.LONG);

    static final class Key implements KeySelector<Tuple3<Long, Long, Long>, Long> {
        @Override
        public Long getKey(Tuple3<Long, Long, Long> t) {
            return t.f0 * 1_000_003L + t.f1;
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events
            .transform("preagg", PARTIAL, new PreAgg())
            .keyBy(new Key())
            .transform("agg", InternalTypeInfo.of(OUT), new HourAgg());

        Plumbing.sink(rows, OUT, new String[] {"hour", "pu_zone"}, a);
        env.execute(a.get("job-name"));
    }
}
