package exp2.candidate;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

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

    static final String[] KEY = {};

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = null; // TODO: compute y1 from events

        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }
}
