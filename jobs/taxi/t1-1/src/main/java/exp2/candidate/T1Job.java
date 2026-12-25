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
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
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

    /** The output key (upsert). A method, not a static array: a static array is mutable. */
    static String[] key() {
        return new String[] {"pu_zone"};
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        env.getConfig().enableObjectReuse();
        DataStream<Ev> ev = events.flatMap(new Project()).returns(new EvType()).name("project");
        DataStream<Part> parts = ev.keyBy(new TripPage()).transform("join", TypeInformation.of(Part.class), new JoinOp());
        DataStream<RowData> rows = parts.keyBy(new ZoneKey())
            .transform("agg", InternalTypeInfo.of(OUT), new AggOp());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** Pre-filter and projection, chained to the source: a NULL trip joins nothing; keep trip and pu_zone / fare. */
    static final class Project implements FlatMapFunction<RowData, Ev> {
        @Override
        public void flatMap(RowData r, Collector<Ev> out) {
            Ev e = new Ev();
            if (r.getInt(Plumbing.EVENT_TYPE) == Plumbing.PICKUP) {
                RowData p = r.getRow(Plumbing.PICKUP_ROW, 4);
                if (p.isNullAt(Plumbing.P_TRIP)) return;
                e.kind = 0;
                e.trip = p.getLong(Plumbing.P_TRIP);
                e.val = p.isNullAt(Plumbing.P_PU_ZONE) ? Ev.NULL : p.getLong(Plumbing.P_PU_ZONE);
            } else {
                RowData d = r.getRow(Plumbing.DROPOFF_ROW, 6);
                if (d.isNullAt(Plumbing.D_TRIP)) return;
                e.kind = 1;
                e.trip = d.getLong(Plumbing.D_TRIP);
                e.val = d.isNullAt(Plumbing.D_FARE) ? Ev.NULL : d.getLong(Plumbing.D_FARE);
            }
            out.collect(e);
        }
    }

    /** Join key: the trip's 64-trip guard page, so that a page's bits share a key group. */
    static final class TripPage implements KeySelector<Ev, Long> {
        @Override
        public Long getKey(Ev e) {
            return e.trip >> 6;
        }
    }

    static final class ZoneKey implements KeySelector<Part, Long> {
        @Override
        public Long getKey(Part p) {
            return p.zone;
        }
    }
}
