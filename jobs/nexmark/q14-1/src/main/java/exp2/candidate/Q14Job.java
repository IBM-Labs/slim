// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Nexmark q14 (see q14.sql): a stateless filter + projection over bids, chained to the source.
 * No state, so no OwnedState and no guards (Stage 2 has no correctness invariant).
 */
public final class Q14Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "bidTimeType", "dateTime", "extra", "c_counts"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new DecimalType(23, 3), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar(), new BigIntType()});

    /** The skeleton's KEY: none (append-only). A method, so that no static array (mutable) is shared. */
    static String[] key() {
        return new String[] {};
    }

    /** 1e6 < 0.908 * price < 5e7  <=>  1e9 < 908 * price < 5e10  <=>  MIN_PRICE <= price <= MAX_PRICE (exact). */
    static final long MIN_PRICE = 1_101_322L, MAX_PRICE = 55_066_079L;

    static final StringData DAY = StringData.fromString("dayTime");
    static final StringData NIGHT = StringData.fromString("nightTime");
    static final StringData OTHER = StringData.fromString("otherTime");

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events.flatMap(new Calc()).returns(InternalTypeInfo.of(OUT)).name("q14-calc");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    static final class Calc implements FlatMapFunction<RowData, RowData> {
        @Override
        public void flatMap(RowData e, Collector<RowData> out) {
            if (e.isNullAt(Plumbing.EVENT_TYPE) || e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            if (b.isNullAt(Plumbing.B_PRICE)) {
                return;
            }
            long price = b.getLong(Plumbing.B_PRICE);
            if (price < MIN_PRICE || price > MAX_PRICE) {
                return;
            }
            GenericRowData r = new GenericRowData(7);
            r.setField(0, b.isNullAt(Plumbing.B_AUCTION) ? null : b.getLong(Plumbing.B_AUCTION));
            r.setField(1, b.isNullAt(Plumbing.B_BIDDER) ? null : b.getLong(Plumbing.B_BIDDER));
            r.setField(2, DecimalData.fromBigDecimal(BigDecimal.valueOf(price * 908L, 3), 23, 3));
            if (b.isNullAt(Plumbing.B_DATE_TIME)) {
                r.setField(3, OTHER); // HOUR(NULL) is NULL: every CASE branch is not TRUE
                r.setField(4, null);
            } else {
                var ts = b.getTimestamp(Plumbing.B_DATE_TIME, 3);
                long hour = Math.floorMod(ts.getMillisecond(), 86_400_000L) / 3_600_000L;
                r.setField(3, hour >= 8 && hour <= 18 ? DAY : (hour <= 6 || hour >= 20) ? NIGHT : OTHER);
                r.setField(4, ts);
            }
            long c = 0;
            if (b.isNullAt(Plumbing.B_EXTRA)) {
                r.setField(5, null);
            } else {
                StringData x = b.getString(Plumbing.B_EXTRA);
                r.setField(5, x);
                // The generator's strings carry their Java String (counting on it avoids encoding UTF-8);
                // Kafka's carry bytes ('c' is ASCII: in UTF-8 its byte never occurs inside a multi-byte character).
                Object j = x instanceof BinaryStringData bs ? bs.getJavaObject() : null;
                if (j != null) {
                    String t = (String) j;
                    for (int i = 0, n = t.length(); i < n; i++) {
                        if (t.charAt(i) == 'c') {
                            c++;
                        }
                    }
                } else {
                    for (byte y : x.toBytes()) {
                        if (y == 'c') {
                            c++;
                        }
                    }
                }
            }
            r.setField(6, c);
            out.collect(r);
        }
    }
}
