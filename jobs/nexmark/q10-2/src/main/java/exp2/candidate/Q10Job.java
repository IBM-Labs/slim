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
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.types.RowKind;
import org.apache.flink.types.variant.Variant;
import org.apache.flink.util.Collector;

import java.time.LocalDate;
import java.util.Map;

/**
 * Nexmark q10 (see q10.sql). The plumbing (source, decoding, sink) is fixed in {@link Plumbing};
 * everything between {@code events} and {@code sink} is yours to write.
 *
 * <p>Stateless (Stage 1: one Map; Stage 2: no invariants; Stage 4: no state): one flatMap chained
 * to the source keeps bids, projects their fields and derives dt/hm from the timestamp's epoch
 * millis (wall-clock encoded, no time zone). The day and minute strings are cached, since
 * consecutive bids almost always share them. Output: append-only stream.
 */
public final class Q10Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "dateTime", "extra", "dt", "hm"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar()});

    /** The output key: none (append-only). A method, not a static array, which would be shared mutable state. */
    static String[] key() {
        return new String[0];
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        // No operator keeps a reference to an input or output record across calls.
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events.flatMap(new BidRows())
            .returns(InternalTypeInfo.of(OUT)).name("q10-calc");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /**
     * The output row as a view over the source's bid row (no copy, no boxing): OUT's fields
     * auction, bidder, price, dateTime, extra map to the bid's fields, dt and hm to the cached strings.
     * Valid until the next record, which is all object reuse needs (the sink serializes at once).
     */
    static final class BidView implements RowData {
        RowData b;
        StringData dt, hm;

        /** Position in the bid row of OUT's field i (i < 5). */
        private static int src(int i) {
            switch (i) {
                case 0: return Plumbing.B_AUCTION;
                case 1: return Plumbing.B_BIDDER;
                case 2: return Plumbing.B_PRICE;
                case 3: return Plumbing.B_DATE_TIME;
                default: return Plumbing.B_EXTRA;
            }
        }

        @Override public int getArity() { return 7; }
        @Override public RowKind getRowKind() { return RowKind.INSERT; }
        @Override public void setRowKind(RowKind k) { throw new UnsupportedOperationException(); }
        @Override public boolean isNullAt(int i) { return i < 5 ? b.isNullAt(src(i)) : (i == 5 ? dt : hm) == null; }
        @Override public long getLong(int i) { return b.getLong(src(i)); }
        @Override public TimestampData getTimestamp(int i, int p) { return b.getTimestamp(src(i), p); }
        @Override public StringData getString(int i) { return i < 5 ? b.getString(src(i)) : (i == 5 ? dt : hm); }
        @Override public boolean getBoolean(int i) { throw new UnsupportedOperationException(); }
        @Override public byte getByte(int i) { throw new UnsupportedOperationException(); }
        @Override public short getShort(int i) { throw new UnsupportedOperationException(); }
        @Override public int getInt(int i) { throw new UnsupportedOperationException(); }
        @Override public float getFloat(int i) { throw new UnsupportedOperationException(); }
        @Override public double getDouble(int i) { throw new UnsupportedOperationException(); }
        @Override public DecimalData getDecimal(int i, int p, int s) { throw new UnsupportedOperationException(); }
        @Override public <T> RawValueData<T> getRawValue(int i) { throw new UnsupportedOperationException(); }
        @Override public byte[] getBinary(int i) { throw new UnsupportedOperationException(); }
        @Override public ArrayData getArray(int i) { throw new UnsupportedOperationException(); }
        @Override public MapData getMap(int i) { throw new UnsupportedOperationException(); }
        @Override public RowData getRow(int i, int n) { throw new UnsupportedOperationException(); }
        @Override public Variant getVariant(int i) { throw new UnsupportedOperationException(); }
    }

    /** Filter event_type = 2, project the bid, DATE_FORMAT 'yyyy-MM-dd' and 'HH:mm'. */
    static final class BidRows implements FlatMapFunction<RowData, RowData> {
        private static final long DAY_MS = 86_400_000L, MIN_MS = 60_000L;

        private transient BidView out;
        private long day = Long.MIN_VALUE, minute = Long.MIN_VALUE;
        private transient StringData dt, hm;

        @Override
        public void flatMap(RowData e, Collector<RowData> c) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            TimestampData ts = b.getTimestamp(Plumbing.B_DATE_TIME, 3);
            long ms = ts.getMillisecond();
            long m = Math.floorDiv(ms, MIN_MS);
            if (m != minute) {
                minute = m;
                long d = Math.floorDiv(ms, DAY_MS);
                if (d != day) {
                    day = d;
                    dt = StringData.fromString(LocalDate.ofEpochDay(d).toString());
                }
                int mod = (int) Math.floorMod(m, 1440L);
                int h = mod / 60, mi = mod % 60;
                byte[] s = {(byte) ('0' + h / 10), (byte) ('0' + h % 10), ':', (byte) ('0' + mi / 10), (byte) ('0' + mi % 10)};
                hm = StringData.fromBytes(s);
            }
            BidView o = out;
            if (o == null) {
                o = out = new BidView();
            }
            o.b = b;
            o.dt = dt;
            o.hm = hm;
            c.collect(o);
        }
    }
}
