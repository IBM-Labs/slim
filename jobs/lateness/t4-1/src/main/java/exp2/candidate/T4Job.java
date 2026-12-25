// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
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
 * Trace t4 (see t4.sql): COUNT(*) of pickups per (day, pu_zone), upsert.
 *
 * <p>Two operators: {@link PreAgg}, chained to the source, drops dropoffs and sums pickups per (epoch day, zone) in
 * a small buffer that it flushes on every watermark, before every checkpoint barrier and at end of input (no state);
 * {@link DayZoneAgg}, keyed by a pure function of (day, zone), holds one dense counter page per open day on the heap
 * (snapshotted through {@link OwnedState}), emits changed rows before every barrier, and retires a day once the
 * watermark passes its end, guarding no_late_records.
 */
public final class T4Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"day", "pu_zone", "pickups"},
        new LogicalType[] {Plumbing.varchar(), new BigIntType(), new BigIntType()});

    /** A (day, zone) partial count: f0 epoch day, f1 zone (NULL_ZONE for NULL), f2 count. */
    static final TypeInformation<Tuple3<Long, Long, Long>> DELTA = Types.TUPLE(Types.LONG, Types.LONG, Types.LONG);

    /** Code of a NULL pu_zone. */
    static final long NULL_ZONE = Long.MIN_VALUE;

    static final long DAY_MS = 86_400_000L;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events
            .transform("preagg", DELTA, new PreAgg())
            .keyBy(d -> d.f0 * 1_000_003L + d.f1, Types.LONG)
            .transform("agg", InternalTypeInfo.of(OUT), new DayZoneAgg());

        Plumbing.sink(rows, OUT, new String[] {"day", "pu_zone"}, a);
        env.execute(a.get("job-name"));
    }
}
