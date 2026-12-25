// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.util.Collector;

/**
 * Chained to the source. Keeps a direct-mapped cache of the 10 best prices this subtask forwarded per auction
 * (a forgettable cache, not state: losing an entry only forwards more). A bid not above the 10th forwarded price
 * of its auction cannot enter the auction's top 10 (those 10 bids reach the operator before it on the same
 * channel), so it is dropped.
 */
final class PreFilter extends RichFlatMapFunction<RowData, Bid> {
    private static final int SLOTS = 1 << 16;
    private transient long[] ids;
    private transient long[] prices; // SLOTS x 10, descending
    private transient byte[] counts;
    private transient DataOutputSerializer out;
    private transient DataOutputSerializer blk;

    @Override
    public void open(org.apache.flink.api.common.functions.OpenContext ctx) {
        ids = new long[SLOTS];
        java.util.Arrays.fill(ids, Long.MIN_VALUE);
        prices = new long[SLOTS * 10];
        counts = new byte[SLOTS];
        out = new DataOutputSerializer(256);
        blk = new DataOutputSerializer(256);
    }

    @Override
    public void flatMap(RowData e, Collector<Bid> c) throws Exception {
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
            return;
        }
        RowData b = e.getRow(Plumbing.BID_ROW, 7);
        long auction = b.getLong(Plumbing.B_AUCTION);
        long price = b.getLong(Plumbing.B_PRICE);
        int s = (int) (mix(auction) & (SLOTS - 1));
        if (ids[s] != auction) {
            ids[s] = auction;
            counts[s] = 0;
        }
        int n = counts[s];
        int base = s * 10;
        int p = n;
        while (p > 0 && prices[base + p - 1] < price) {
            p--;
        }
        if (p >= 10) {
            return;
        }
        int last = n < 10 ? n : 9;
        for (int i = last; i > p; i--) {
            prices[base + i] = prices[base + i - 1];
        }
        prices[base + p] = price;
        if (n < 10) {
            counts[s] = (byte) (n + 1);
        }
        c.collect(new Bid(auction, price, encode(b)));
    }

    /**
     * Wire payload: dateTime, bidder (varint), the byte length of the (channel, url) block and the block (each an int
     * length, -1 for null, and its bytes), then extra already in the heap encoding ({@link Top10}): -1 for null, else
     * a flag, its length (varint) and either its bytes (flag 0) or, when every byte is in 64..127, 6 bits per byte
     * (flag 1). Top10 keeps everything after the block as is.
     */
    private byte[] encode(RowData b) throws java.io.IOException {
        out.clear();
        out.writeLong(b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond());
        varint(out, b.getLong(Plumbing.B_BIDDER));
        blk.clear();
        str(b, Plumbing.B_CHANNEL);
        str(b, Plumbing.B_URL);
        out.writeInt(blk.length());
        out.write(blk.getSharedBuffer(), 0, blk.length());
        if (b.isNullAt(Plumbing.B_EXTRA)) {
            out.writeByte(-1);
            return out.getCopyOfBuffer();
        }
        byte[] u = b.getString(Plumbing.B_EXTRA).toBytes();
        int len = u.length;
        boolean six = true;
        for (int k = 0; k < len; k++) {
            if ((u[k] & 0xC0) != 0x40) {
                six = false;
                break;
            }
        }
        out.writeByte(six ? 1 : 0);
        varint(out, len);
        if (!six) {
            out.write(u, 0, len);
        } else {
            int acc = 0, bits = 0;
            for (int k = 0; k < len; k++) {
                acc = (acc << 6) | (u[k] & 0x3F);
                bits += 6;
                if (bits >= 8) {
                    bits -= 8;
                    out.writeByte(acc >>> bits);
                    acc &= (1 << bits) - 1;
                }
            }
            if (bits > 0) {
                out.writeByte(acc << (8 - bits));
            }
        }
        return out.getCopyOfBuffer();
    }

    static void varint(DataOutputSerializer o, long v) throws java.io.IOException {
        while ((v & ~0x7FL) != 0) {
            o.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        o.writeByte((int) v);
    }

    private void str(RowData b, int i) throws java.io.IOException {
        if (b.isNullAt(i)) {
            blk.writeInt(-1);
            return;
        }
        byte[] u = b.getString(i).toBytes();
        blk.writeInt(u.length);
        blk.write(u);
    }

    static long mix(long x) {
        x *= 0x9E3779B97F4A7C15L;
        return x ^ (x >>> 29);
    }

    static StringData readStr(org.apache.flink.core.memory.DataInputDeserializer in) throws java.io.IOException {
        int n = in.readInt();
        if (n < 0) {
            return null;
        }
        byte[] u = new byte[n];
        in.readFully(u);
        return StringData.fromBytes(u);
    }
}
