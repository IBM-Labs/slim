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
 * Nexmark q15 (see q15.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: upsert stream keyed by day (the last value per key is the result),
 * columns as in q15.sql.
 */
public final class Q15Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"day", "total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "total_bidders", "rank1_bidders", "rank2_bidders", "rank3_bidders", "total_auctions", "rank1_auctions", "rank2_auctions", "rank3_auctions"},
        new LogicalType[] {Plumbing.varchar(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType()});

    static final String[] KEY = {"day"};

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = null; // TODO: compute q15 from events

        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }
}
