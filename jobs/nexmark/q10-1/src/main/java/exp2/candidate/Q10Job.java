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
import org.apache.flink.util.Collector;

import java.time.LocalDate;
import java.util.Map;

/**
 * Nexmark q10 (see q10.sql). One stateless operator chained to the source: keep bids, project to
 * the output row, format dt/hm from the bid's epoch millis (no time zone) with integer arithmetic,
 * caching the strings per day and per minute. No shuffle, no state, one reused output row.
 */
public final class Q10Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "dateTime", "extra", "dt", "hm"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar()});

    static final java.util.List<String> KEY = java.util.List.of();

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events.flatMap(new Project())
            .returns(InternalTypeInfo.of(OUT)).name("q10-project");

        Plumbing.sink(rows, OUT, KEY.toArray(new String[0]), a);
        env.execute(a.get("job-name"));
    }

    static final class Project implements FlatMapFunction<RowData, RowData> {
        private static final long DAY = 86_400_000L, MIN = 60_000L;
        private transient View out;
        private long day = Long.MIN_VALUE, minute = Long.MIN_VALUE;
        private transient StringData dt, hm;

        @Override
        public void flatMap(RowData e, Collector<RowData> c) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long ms = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            long m = Math.floorDiv(ms, MIN);
            if (m != minute) {
                minute = m;
                long d = Math.floorDiv(ms, DAY);
                if (d != day) {
                    day = d;
                    dt = StringData.fromString(LocalDate.ofEpochDay(d).toString());
                }
                int mod = (int) Math.floorMod(m, 1440L);
                int h = mod / 60, mi = mod % 60;
                hm = StringData.fromString(new String(new char[] {
                    (char) ('0' + h / 10), (char) ('0' + h % 10), ':', (char) ('0' + mi / 10), (char) ('0' + mi % 10)}));
            }
            if (out == null) {
                out = new View();
            }
            out.b = b;
            out.dt = dt;
            out.hm = hm;
            c.collect(out);
        }
    }

    /**
     * Output row as a view of the bid row: fields 0..4 map to bid fields auction, bidder, price,
     * dateTime, extra; 5 and 6 are the cached dt/hm strings. Reused per record (object reuse;
     * the sink serializes or discards it before the next record).
     */
    static final class View implements RowData {
        private static int src(int i) {
            switch (i) {
                case 0: return Plumbing.B_AUCTION;
                case 1: return Plumbing.B_BIDDER;
                case 2: return Plumbing.B_PRICE;
                case 3: return Plumbing.B_DATE_TIME;
                default: return Plumbing.B_EXTRA;
            }
        }
        RowData b;
        StringData dt, hm;

        @Override public int getArity() { return 7; }
        @Override public RowKind getRowKind() { return RowKind.INSERT; }
        @Override public void setRowKind(RowKind k) { if (k != RowKind.INSERT) throw new UnsupportedOperationException(); }
        @Override public boolean isNullAt(int i) { return i < 5 ? b.isNullAt(src(i)) : false; }
        @Override public boolean getBoolean(int i) { throw new UnsupportedOperationException(); }
        @Override public byte getByte(int i) { throw new UnsupportedOperationException(); }
        @Override public short getShort(int i) { throw new UnsupportedOperationException(); }
        @Override public int getInt(int i) { throw new UnsupportedOperationException(); }
        @Override public long getLong(int i) { return b.getLong(src(i)); }
        @Override public float getFloat(int i) { throw new UnsupportedOperationException(); }
        @Override public double getDouble(int i) { throw new UnsupportedOperationException(); }
        @Override public StringData getString(int i) { return i == 4 ? b.getString(Plumbing.B_EXTRA) : i == 5 ? dt : hm; }
        @Override public DecimalData getDecimal(int i, int p, int s) { throw new UnsupportedOperationException(); }
        @Override public TimestampData getTimestamp(int i, int p) { return b.getTimestamp(Plumbing.B_DATE_TIME, p); }
        @Override public <T> RawValueData<T> getRawValue(int i) { throw new UnsupportedOperationException(); }
        @Override public byte[] getBinary(int i) { throw new UnsupportedOperationException(); }
        @Override public ArrayData getArray(int i) { throw new UnsupportedOperationException(); }
        @Override public MapData getMap(int i) { throw new UnsupportedOperationException(); }
        @Override public RowData getRow(int i, int n) { throw new UnsupportedOperationException(); }
        @Override public org.apache.flink.types.variant.Variant getVariant(int i) { throw new UnsupportedOperationException(); }
    }
}
