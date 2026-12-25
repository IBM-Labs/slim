package exp2.candidate;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import java.util.Map;

/** Trace t0 (t0.sql): every dropoff, projected; no state. The generator floor of the trace's speed check. */
public final class T0Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"trip", "do_zone", "fare", "dateTime"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3)});

    static final String[] KEY = {};

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);
        DataStream<RowData> rows = events
            .filter(e -> e.getInt(Plumbing.EVENT_TYPE) == Plumbing.DROPOFF)
            .map(e -> {
                RowData d = e.getRow(Plumbing.DROPOFF_ROW, 6);
                return (RowData) GenericRowData.of(d.getLong(Plumbing.D_TRIP), d.getLong(Plumbing.D_DO_ZONE),
                    d.getLong(Plumbing.D_FARE), d.getTimestamp(Plumbing.D_DATE_TIME, 3));
            })
            .returns(org.apache.flink.table.runtime.typeutils.InternalTypeInfo.of(OUT))
            .name("project");
        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }
}
