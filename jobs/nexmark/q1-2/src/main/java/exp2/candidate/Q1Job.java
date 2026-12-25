// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RawValueData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Nexmark q1 (see q1.sql): a single stateless map, chained to the source. Each bid is emitted as a
 * view over the source's bid row (no copy); the price, CAST(0.908 * price AS DECIMAL(23, 3)), is
 * exact in long arithmetic as price * 908 thousandths and only materialized when the sink reads it.
 * No state, no invariants, no guards (Stages 2-4).
 */
public final class Q1Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new DecimalType(23, 3), new TimestampType(3), Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        // Safe: no operator keeps a reference to a record after emitting it.
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events.flatMap(new ToEuro())
            .returns(InternalTypeInfo.of(OUT)).name("calc_bid_to_euro");

        String[] key = {}; // KEY: none, the output is append-only
        Plumbing.sink(rows, OUT, key, a);
        env.execute(a.get("job-name"));
    }

    /** Filter bids and project them to OUT through a reused view. */
    static final class ToEuro implements FlatMapFunction<RowData, RowData> {
        private transient BidView view;

        @Override
        public void flatMap(RowData e, Collector<RowData> out) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID || e.isNullAt(Plumbing.BID_ROW)) {
                return;
            }
            BidView v = view;
            if (v == null) {
                v = view = new BidView();
            }
            v.bid = e.getRow(Plumbing.BID_ROW, 7);
            out.collect(v);
        }
    }

    /** OUT = (auction, bidder, 0.908 * price, dateTime, extra) of a bid row, computed on read. */
    static final class BidView implements RowData {
        RowData bid;

        /** Position in the bid row of OUT's field pos. */
        private static int src(int pos) {
            switch (pos) {
                case 0: return Plumbing.B_AUCTION;
                case 1: return Plumbing.B_BIDDER;
                case 2: return Plumbing.B_PRICE;
                case 3: return Plumbing.B_DATE_TIME;
                default: return Plumbing.B_EXTRA;
            }
        }

        @Override public int getArity() { return 5; }
        @Override public RowKind getRowKind() { return RowKind.INSERT; }
        @Override public void setRowKind(RowKind kind) { throw new UnsupportedOperationException(); }
        @Override public boolean isNullAt(int pos) { return bid.isNullAt(src(pos)); }
        @Override public long getLong(int pos) { return bid.getLong(src(pos)); }
        @Override public TimestampData getTimestamp(int pos, int precision) { return bid.getTimestamp(src(pos), precision); }
        @Override public StringData getString(int pos) { return bid.getString(src(pos)); }

        @Override
        public DecimalData getDecimal(int pos, int precision, int scale) {
            // price is BIGINT; 0.908 * price has scale 3 exactly (price * 908 fits a long for any bid price).
            long p = bid.getLong(Plumbing.B_PRICE);
            return DecimalData.fromBigDecimal(BigDecimal.valueOf(Math.multiplyExact(p, 908L), 3), precision, scale);
        }

        @Override public boolean getBoolean(int pos) { throw new UnsupportedOperationException(); }
        @Override public byte getByte(int pos) { throw new UnsupportedOperationException(); }
        @Override public short getShort(int pos) { throw new UnsupportedOperationException(); }
        @Override public int getInt(int pos) { throw new UnsupportedOperationException(); }
        @Override public float getFloat(int pos) { throw new UnsupportedOperationException(); }
        @Override public double getDouble(int pos) { throw new UnsupportedOperationException(); }
        @Override public <T> RawValueData<T> getRawValue(int pos) { throw new UnsupportedOperationException(); }
        @Override public byte[] getBinary(int pos) { throw new UnsupportedOperationException(); }
        @Override public ArrayData getArray(int pos) { throw new UnsupportedOperationException(); }
        @Override public MapData getMap(int pos) { throw new UnsupportedOperationException(); }
        @Override public org.apache.flink.types.variant.Variant getVariant(int pos) { throw new UnsupportedOperationException(); }
        @Override public RowData getRow(int pos, int numFields) { throw new UnsupportedOperationException(); }
    }
}
