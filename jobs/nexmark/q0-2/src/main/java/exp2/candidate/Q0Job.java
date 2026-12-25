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
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RawValueData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.types.RowKind;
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

    /** Output key: none (append-only); passed to {@link Plumbing#sink} as an empty array. */
    static String[] key() {
        return new String[0];
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);

        // Stateless: filter bids, project five fields as a view over the source's nested bid row (no copy).
        // Object reuse is safe: no operator keeps a reference to a record after emitting it.
        env.getConfig().enableObjectReuse();
        DataStream<RowData> rows = events
            .flatMap(new BidProjection())
            .returns(InternalTypeInfo.of(OUT))
            .name("q0-calc");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** Keeps bid events and emits a reused projecting view of their nested bid row. */
    static final class BidProjection implements FlatMapFunction<RowData, RowData> {
        private transient BidView view;

        @Override
        public void flatMap(RowData e, Collector<RowData> out) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            if (view == null) {
                view = new BidView();
            }
            view.bid = e.getRow(Plumbing.BID_ROW, 7);
            out.collect(view);
        }
    }

    /** OUT (auction, bidder, price, dateTime, extra) over a bid row (auction, bidder, price, channel, url, dateTime, extra). */
    static final class BidView implements RowData {
        private static int m(int pos) {
            return pos < 3 ? pos : pos + 2; // 0,1,2 -> auction, bidder, price; 3,4 -> dateTime(5), extra(6)
        }

        RowData bid;

        @Override public int getArity() { return 5; }
        @Override public RowKind getRowKind() { return RowKind.INSERT; }
        @Override public void setRowKind(RowKind kind) { if (kind != RowKind.INSERT) throw new UnsupportedOperationException(); }
        @Override public boolean isNullAt(int pos) { return bid.isNullAt(m(pos)); }
        @Override public boolean getBoolean(int pos) { return bid.getBoolean(m(pos)); }
        @Override public byte getByte(int pos) { return bid.getByte(m(pos)); }
        @Override public short getShort(int pos) { return bid.getShort(m(pos)); }
        @Override public int getInt(int pos) { return bid.getInt(m(pos)); }
        @Override public long getLong(int pos) { return bid.getLong(m(pos)); }
        @Override public float getFloat(int pos) { return bid.getFloat(m(pos)); }
        @Override public double getDouble(int pos) { return bid.getDouble(m(pos)); }
        @Override public StringData getString(int pos) { return bid.getString(m(pos)); }
        @Override public DecimalData getDecimal(int pos, int p, int s) { return bid.getDecimal(m(pos), p, s); }
        @Override public TimestampData getTimestamp(int pos, int p) { return bid.getTimestamp(m(pos), p); }
        @Override public <T> RawValueData<T> getRawValue(int pos) { return bid.getRawValue(m(pos)); }
        @Override public byte[] getBinary(int pos) { return bid.getBinary(m(pos)); }
        @Override public ArrayData getArray(int pos) { return bid.getArray(m(pos)); }
        @Override public MapData getMap(int pos) { return bid.getMap(m(pos)); }
        @Override public RowData getRow(int pos, int n) { return bid.getRow(m(pos), n); }
        @Override public org.apache.flink.types.variant.Variant getVariant(int pos) { return bid.getVariant(m(pos)); }
    }
}
