// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RawValueData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.types.RowKind;

/**
 * One output row of q20 (schema {@code Q20Job.OUT}) over the joined bid's fields and the packed category-10 auction
 * row (see {@code Q20Job.pack}) at {@code x[xp..]}. Fields are read on demand: no boxing or per-field objects.
 * Reused by the join (object reuse; the chained sink consumes it before the next row).
 */
final class OutRow implements RowData {
    long auction, bidder, price, bidTime;
    byte[] channel, url, bidExtra;
    byte[] x;
    int xp;
    private RowKind kind = RowKind.INSERT;

    @Override public int getArity() { return 16; }
    @Override public RowKind getRowKind() { return kind; }
    @Override public void setRowKind(RowKind k) { kind = k; }

    /** Offset in x of the length of auction string k (0 itemName, 1 description, 2 extra). */
    private int strAt(int k) {
        int p = xp + 40;
        for (int i = 0; i < k; i++) {
            int n = Q20Job.getInt(x, p);
            p += 4 + Math.max(n, 0);
        }
        return p;
    }

    private static int auctionStr(int pos) {
        return pos == 7 ? 0 : pos == 8 ? 1 : pos == 15 ? 2 : -1;
    }

    @Override
    public boolean isNullAt(int pos) {
        switch (pos) {
            case 3: return channel == null;
            case 4: return url == null;
            case 6: return bidExtra == null;
            case 7: case 8: case 15: return Q20Job.getInt(x, strAt(auctionStr(pos))) < 0;
            default: return false;
        }
    }

    @Override
    public long getLong(int pos) {
        switch (pos) {
            case 0: return auction;
            case 1: return bidder;
            case 2: return price;
            case 9: return Q20Job.getLong(x, xp);
            case 10: return Q20Job.getLong(x, xp + 8);
            case 13: return Q20Job.getLong(x, xp + 32);
            case 14: return 10L;
            default: throw new UnsupportedOperationException("getLong " + pos);
        }
    }

    @Override
    public TimestampData getTimestamp(int pos, int precision) {
        switch (pos) {
            case 5: return TimestampData.fromEpochMillis(bidTime);
            case 11: return TimestampData.fromEpochMillis(Q20Job.getLong(x, xp + 16));
            case 12: return TimestampData.fromEpochMillis(Q20Job.getLong(x, xp + 24));
            default: throw new UnsupportedOperationException("getTimestamp " + pos);
        }
    }

    @Override
    public StringData getString(int pos) {
        switch (pos) {
            case 3: return Q20Job.str(channel);
            case 4: return Q20Job.str(url);
            case 6: return Q20Job.str(bidExtra);
            case 7: case 8: case 15: {
                int p = strAt(auctionStr(pos));
                int n = Q20Job.getInt(x, p);
                return n < 0 ? null : StringData.fromBytes(x, p + 4, n);
            }
            default: throw new UnsupportedOperationException("getString " + pos);
        }
    }

    @Override public boolean getBoolean(int pos) { throw new UnsupportedOperationException(); }
    @Override public byte getByte(int pos) { throw new UnsupportedOperationException(); }
    @Override public short getShort(int pos) { throw new UnsupportedOperationException(); }
    @Override public int getInt(int pos) { throw new UnsupportedOperationException(); }
    @Override public float getFloat(int pos) { throw new UnsupportedOperationException(); }
    @Override public double getDouble(int pos) { throw new UnsupportedOperationException(); }
    @Override public DecimalData getDecimal(int pos, int p, int s) { throw new UnsupportedOperationException(); }
    @Override public <T> RawValueData<T> getRawValue(int pos) { throw new UnsupportedOperationException(); }
    @Override public byte[] getBinary(int pos) { throw new UnsupportedOperationException(); }
    @Override public ArrayData getArray(int pos) { throw new UnsupportedOperationException(); }
    @Override public MapData getMap(int pos) { throw new UnsupportedOperationException(); }
    @Override public RowData getRow(int pos, int numFields) { throw new UnsupportedOperationException(); }
    @Override public org.apache.flink.types.variant.Variant getVariant(int pos) { throw new UnsupportedOperationException(); }
}
