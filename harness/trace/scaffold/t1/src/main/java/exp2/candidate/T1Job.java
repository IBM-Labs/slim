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

    static final String[] KEY = {"pu_zone"};

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = null; // TODO: compute t1 from events

        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }
}
