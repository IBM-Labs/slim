// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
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

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.table.data.utils.ProjectedRowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q0 (see q0.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: append-only stream (the multiset of rows is the result),
 * columns as in q0.sql.
 */
public final class Q0Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3), Plumbing.varchar()});

    /** Output key: none (append-only). A method, not a static array field, so no static mutable state exists. */
    static String[] key() {
        return new String[] {};
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        // Stateless: no object retained, so chained operators may pass the same objects through.
        env.getConfig().enableObjectReuse();
        DataStream<RowData> rows = events
            .flatMap(new BidProjection())
            .returns(InternalTypeInfo.of(OUT))
            .name("q0-filter-project");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** Keeps bids and projects them to (auction, bidder, price, dateTime, extra) as a view, without copying. */
    static final class BidProjection implements FlatMapFunction<RowData, RowData> {
        private transient ProjectedRowData view;

        @Override
        public void flatMap(RowData event, Collector<RowData> out) {
            if (event.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            if (view == null) {
                view = ProjectedRowData.from(new int[] {
                    Plumbing.B_AUCTION, Plumbing.B_BIDDER, Plumbing.B_PRICE, Plumbing.B_DATE_TIME, Plumbing.B_EXTRA});
            }
            out.collect(view.replaceRow(event.getRow(Plumbing.BID_ROW, 7)));
        }
    }
}
