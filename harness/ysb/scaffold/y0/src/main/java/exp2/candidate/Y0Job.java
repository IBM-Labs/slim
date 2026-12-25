package exp2.candidate;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.util.Map;

/** YSB y0 (y0.sql): every view event's ad_id and event_time; no state. The floor of YSB's speed check (as the trace's t0). */
public final class Y0Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"ad_id", "event_time"},
        new LogicalType[] {Plumbing.varchar(), new BigIntType()});

    static final String[] KEY = {};

    static final StringData VIEW = StringData.fromString("view");

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);
        DataStream<RowData> rows = events
            .filter(e -> VIEW.equals(e.getString(Plumbing.EVENT_TYPE)))
            .map(e -> (RowData) GenericRowData.of(e.getString(Plumbing.AD_ID), e.getLong(Plumbing.EVENT_TIME)))
            .returns(org.apache.flink.table.runtime.typeutils.InternalTypeInfo.of(OUT))
            .name("project");
        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }
}
