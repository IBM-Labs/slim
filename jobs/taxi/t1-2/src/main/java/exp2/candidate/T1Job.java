// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Trace t1 (see t1.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: upsert stream keyed by pu_zone (the last row per key is the result), columns as in t1.sql.
 */
public final class T1Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"pu_zone", "trips", "fare"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType()});

    /** The output key (pu_zone); a fresh array each call, so no static mutable field. */
    static String[] key() {
        return new String[] {"pu_zone"};
    }

    static final class Project implements FlatMapFunction<RowData, Tuple2<Long, Long>> {
        private final Tuple2<Long, Long> out = new Tuple2<>();

        private static long tag(RowData r, int i, int side) {
            if (r.isNullAt(i)) return 2 | side;
            long v = r.getLong(i);
            if (v > (Long.MAX_VALUE >> 3) || v < (Long.MIN_VALUE >> 3)) {
                throw new IllegalStateException("value out of the tagged range: " + v);
            }
            return v << 2 | side;
        }

        @Override
        public void flatMap(RowData e, Collector<Tuple2<Long, Long>> c) {
            if (e.getInt(Plumbing.EVENT_TYPE) == Plumbing.PICKUP) {
                RowData p = e.getRow(Plumbing.PICKUP_ROW, 4);
                if (p.isNullAt(Plumbing.P_TRIP)) return; // a NULL trip joins nothing
                out.f0 = p.getLong(Plumbing.P_TRIP);
                out.f1 = tag(p, Plumbing.P_PU_ZONE, 0);
            } else {
                RowData d = e.getRow(Plumbing.DROPOFF_ROW, 6);
                if (d.isNullAt(Plumbing.D_TRIP)) return;
                out.f0 = d.getLong(Plumbing.D_TRIP);
                out.f1 = tag(d, Plumbing.D_FARE, 1);
            }
            c.collect(out);
        }
    }

    static final class PageKey implements KeySelector<Tuple2<Long, Long>, Long> {
        @Override
        public Long getKey(Tuple2<Long, Long> t) {
            return t.f0 >> 6;
        }
    }

    static final class ZoneKey implements KeySelector<Tuple4<Long, Long, Long, Long>, Long> {
        @Override
        public Long getKey(Tuple4<Long, Long, Long, Long> t) {
            return t.f0;
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();

        // projection before the shuffle, chained to the source: (trip, tag), tag = value << 2 | null << 1 | side
        DataStream<Tuple2<Long, Long>> proj = events.flatMap(new Project())
            .returns(Types.TUPLE(Types.LONG, Types.LONG)).name("project");

        DataStream<Tuple4<Long, Long, Long, Long>> partials = proj
            .keyBy(new PageKey())
            .transform("join", Types.TUPLE(Types.LONG, Types.LONG, Types.LONG, Types.LONG), new JoinOp());

        DataStream<RowData> rows = partials
            .keyBy(new ZoneKey())
            .transform("agg", InternalTypeInfo.of(OUT), new AggOp());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }
}
