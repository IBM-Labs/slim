// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Nexmark q14 (see q14.sql). Stateless: one filter + projection over bids, chained to the source
 * (source -> calc -> sink, no shuffle, no state). The price predicate is evaluated exactly in
 * integers: 0.908 * price is the DECIMAL with unscaled value 908 * price and scale 3.
 */
public final class Q14Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "bidTimeType", "dateTime", "extra", "c_counts"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new DecimalType(23, 3), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar(), new BigIntType()});

    public static void main(String[] args) throws Exception {
        final String[] KEY = {}; // append-only output: no key
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events.flatMap(new Calc())
            .returns(InternalTypeInfo.of(OUT)).name("q14-calc");

        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }

    /** WHERE 1000000 < 0.908 * price < 50000000, then the projection of q14.sql. */
    static final class Calc implements FlatMapFunction<RowData, RowData> {
        private static final StringData DAY = StringData.fromString("dayTime");
        private static final StringData NIGHT = StringData.fromString("nightTime");
        private static final StringData OTHER = StringData.fromString("otherTime");
        // 908 * price in (1e9, 5e10) <=> price in [1101322, 55066079]
        private static final long LO = 1_000_000_000L / 908 + 1, HI = (50_000_000_000L - 1) / 908;

        private transient GenericRowData out;

        @Override
        public void flatMap(RowData e, Collector<RowData> c) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID || e.isNullAt(Plumbing.BID_ROW)) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            if (b.isNullAt(Plumbing.B_PRICE)) {
                return;
            }
            long price = b.getLong(Plumbing.B_PRICE);
            if (price < LO || price > HI) {
                return;
            }
            if (out == null) {
                out = new GenericRowData(7);
            }
            out.setField(0, b.isNullAt(Plumbing.B_AUCTION) ? null : b.getLong(Plumbing.B_AUCTION));
            out.setField(1, b.isNullAt(Plumbing.B_BIDDER) ? null : b.getLong(Plumbing.B_BIDDER));
            out.setField(2, DecimalData.fromBigDecimal(BigDecimal.valueOf(908L * price, 3), 23, 3));
            if (b.isNullAt(Plumbing.B_DATE_TIME)) {
                out.setField(3, null);
                out.setField(4, null);
            } else {
                var ts = b.getTimestamp(Plumbing.B_DATE_TIME, 3);
                int h = (int) (Math.floorMod(ts.getMillisecond(), 86_400_000L) / 3_600_000L);
                out.setField(3, h >= 8 && h <= 18 ? DAY : (h <= 6 || h >= 20) ? NIGHT : OTHER);
                out.setField(4, ts);
            }
            if (b.isNullAt(Plumbing.B_EXTRA)) {
                out.setField(5, null);
                out.setField(6, 0L);
            } else {
                StringData x = b.getString(Plumbing.B_EXTRA);
                out.setField(5, x);
                out.setField(6, countC(x));
            }
            c.collect(out);
        }

        /** count_char(extra, 'c'), as the UDF counts it: chars of the Java string (no UTF-8 encoding). */
        private static long countC(StringData s) {
            String x = s.toString();
            long n = 0;
            for (int i = 0, len = x.length(); i < len; i++) {
                if (x.charAt(i) == 'c') {
                    n++;
                }
            }
            return n;
        }
    }
}
