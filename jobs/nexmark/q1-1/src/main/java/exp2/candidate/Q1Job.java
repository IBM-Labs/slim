// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Nexmark q1 (see q1.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>This is a skeleton: it has the output schema and key that the correctness gate checks, and
 * no implementation. Output: append-only stream (the multiset of rows is the result),
 * columns as in q1.sql.
 */
public final class Q1Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new DecimalType(23, 3), new TimestampType(3), Plumbing.varchar()});

    /** Output key: none (append-only). A method, not an array constant, so that no static field is mutable. */
    static String[] key() {
        return new String[0];
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        // Object reuse: the only operator is a stateless map that keeps no reference to its input,
        // and the sink serializes each row before the next one is produced.
        env.getConfig().enableObjectReuse();
        DataStream<RowData> rows = events.flatMap(new ToEuro()).returns(InternalTypeInfo.of(OUT)).name("q1-to-euro");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /**
     * calc_bid_to_euro: keeps bids, projects auction, bidder, dateTime, extra, and computes
     * CAST(0.908 * price AS DECIMAL(23, 3)) exactly: the unscaled value is price * 908 at scale 3.
     * Stateless, so exact for any input order; no invariant is relied on (Stage 2 has none).
     */
    static final class ToEuro implements FlatMapFunction<RowData, RowData> {
        private transient GenericRowData out;

        @Override
        public void flatMap(RowData e, org.apache.flink.util.Collector<RowData> c) {
            if (e.isNullAt(Plumbing.EVENT_TYPE) || e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID
                || e.isNullAt(Plumbing.BID_ROW)) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            if (out == null) {
                out = new GenericRowData(5);
            }
            out.setField(0, b.isNullAt(Plumbing.B_AUCTION) ? null : b.getLong(Plumbing.B_AUCTION));
            out.setField(1, b.isNullAt(Plumbing.B_BIDDER) ? null : b.getLong(Plumbing.B_BIDDER));
            out.setField(2, b.isNullAt(Plumbing.B_PRICE) ? null : euro(b.getLong(Plumbing.B_PRICE)));
            out.setField(3, b.isNullAt(Plumbing.B_DATE_TIME) ? null : b.getTimestamp(Plumbing.B_DATE_TIME, 3));
            out.setField(4, b.isNullAt(Plumbing.B_EXTRA) ? null : b.getString(Plumbing.B_EXTRA));
            c.collect(out);
        }

        static DecimalData euro(long price) {
            long hi = Math.multiplyHigh(price, 908L);
            long lo = price * 908L;
            BigDecimal v = (hi == (lo >> 63)) ? BigDecimal.valueOf(lo, 3)
                : BigDecimal.valueOf(price).multiply(BigDecimal.valueOf(908L)).movePointLeft(3);
            return DecimalData.fromBigDecimal(v, 23, 3);
        }
    }
}
