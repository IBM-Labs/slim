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
 * Nexmark q2 (see q2.sql): {@code SELECT auction, price FROM bid WHERE MOD(auction, 123) = 0}.
 *
 * <p>One stateless operator (Stage 1: calc_filter_project), chained to the source: no shuffle, no state
 * (Stage 3: empty summary; Stage 4: empty balance). It reads only the event type and two longs of the bid row
 * and emits a fresh two-field row for the ~0.8% of bids that pass. Object reuse removes the deep copy of every
 * nested event row between the source and the filter; the filter keeps no reference to its input.
 */
public final class Q2Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "price"},
        new LogicalType[] {new BigIntType(), new BigIntType()});

    /** Output key: none (append-only). A method, not an array field, so that no mutable static exists. */
    static String[] key() {
        return new String[0];
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events
            .flatMap(new Filter())
            .returns(InternalTypeInfo.of(OUT))
            .name("q2-filter-project");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** WHERE MOD(auction, 123) = 0, projected to (auction, price). A null auction fails the predicate, as in SQL. */
    static final class Filter implements FlatMapFunction<RowData, RowData> {
        @Override
        public void flatMap(RowData e, Collector<RowData> out) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            if (b.isNullAt(Plumbing.B_AUCTION)) {
                return;
            }
            long auction = b.getLong(Plumbing.B_AUCTION);
            if (auction % 123 != 0) {
                return;
            }
            GenericRowData r = new GenericRowData(2);
            r.setField(0, auction);
            r.setField(1, b.isNullAt(Plumbing.B_PRICE) ? null : b.getLong(Plumbing.B_PRICE));
            out.collect(r);
        }
    }
}
