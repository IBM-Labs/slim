// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q2 (see q2.sql): a stateless filter and projection, chained to the source.
 * No state, no shuffle, no guard (Stage 2 has no correctness invariant).
 */
public final class Q2Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "price"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events
            .flatMap(new Select())
            .returns(InternalTypeInfo.of(OUT))
            .name("q2-select");

        Plumbing.sink(rows, OUT, new String[0], a); // KEY = {}: append-only
        env.execute(a.get("job-name"));
    }

    /** WHERE MOD(auction, 123) = 0, projected to (auction, price); the output row is reused. */
    static final class Select implements FlatMapFunction<RowData, RowData> {
        private transient GenericRowData out;

        @Override
        public void flatMap(RowData e, Collector<RowData> c) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long auction = b.getLong(Plumbing.B_AUCTION);
            if (auction % 123 != 0) {
                return;
            }
            if (out == null) {
                out = new GenericRowData(2);
            }
            out.setField(0, auction);
            out.setField(1, b.isNullAt(Plumbing.B_PRICE) ? null : b.getLong(Plumbing.B_PRICE));
            c.collect(out);
        }
    }
}
