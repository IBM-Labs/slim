package exp2.candidate;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import java.util.Map;

/**
 * Nexmark q18 (see q18.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: upsert stream keyed by bidder, auction (the last value per key is the result),
 * columns as in q18.sql.
 */
public final class Q18Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar()});

    static final String[] KEY = {"bidder", "auction"};

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = null; // TODO: compute q18 from events

        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }
}
