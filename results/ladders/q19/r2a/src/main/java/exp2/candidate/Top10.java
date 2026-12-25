// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;

import java.io.IOException;

/**
 * Per-auction top 10 by price (Stage 3 summary). Ablation rung r2: the whole summary is Flink-managed keyed state,
 * one {@code ValueState<byte[]>} per auction, read and written per record: the lowest rank changed since the last
 * emission (10 = clean), the count, and per rank (in rank order) the price and the pre-filter payload of the bid as
 * is (bidder, dateTime, the (channel, url) block, extra). Output (upsert by auction, rank) is coalesced as in SLIM's
 * job: an auction's changed ranks are emitted at the next barrier, when the dirty list is full, or at the end of the
 * input. The dirty list only names the auctions with pending output; it is empty at every checkpoint.
 */
final class Top10 extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Bid, RowData>, BoundedOneInput {

    private transient ValueState<byte[]> top; // per auction: dirtyMin, count, count x (price, payload length, payload)
    // scratch of the entry being read (no state)
    private transient long[] prices;
    private transient int[] offs;
    private transient int[] lens;
    private transient long[] dirtyList; // auctions whose entry has dirtyMin < 10
    private transient int dirtyCount;
    private transient StreamRecord<RowData> out;

    private transient DataInputDeserializer in;
    private transient org.apache.flink.core.memory.DataOutputSerializer enc;

    @Override
    public void open() throws Exception {
        super.open();
        top = getRuntimeContext().getState(
            new ValueStateDescriptor<>("top10", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
        prices = new long[10];
        offs = new int[10];
        lens = new int[10];
        enc = new org.apache.flink.core.memory.DataOutputSerializer(256);
        dirtyList = new long[1 << 15];
        out = new StreamRecord<>(null);
        in = new DataInputDeserializer();
    }

    /** Varint of a non-negative-or-any long (prices, lengths) in the state entries. */
    private static void wvar(DataOutputView o, long v) throws IOException {
        while ((v & ~0x7FL) != 0) {
            o.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        o.writeByte((int) v);
    }

    private static long rvar(DataInputView d) throws IOException {
        long v = 0;
        int shift = 0;
        while (true) {
            int b = d.readUnsignedByte();
            v |= (long) (b & 0x7F) << shift;
            if (b < 0x80) {
                return v;
            }
            shift += 7;
        }
    }

    /** Reads an entry's ranks into the scratch arrays (prices, payload offsets and lengths in v); returns the count. */
    private int parse(byte[] v) throws IOException {
        in.setBuffer(v);
        in.readByte();
        int n = in.readByte();
        for (int r = 0; r < n; r++) {
            prices[r] = rvar(in);
            int len = (int) rvar(in);
            offs[r] = in.getPosition();
            lens[r] = len;
            in.skipBytesToRead(len);
        }
        return n;
    }

    @Override
    public void processElement(StreamRecord<Bid> rec) throws Exception {
        Bid b = rec.getValue();
        byte[] v = top.value();
        int n = v == null ? 0 : parse(v);
        int d = v == null ? 10 : v[0];
        long price = b.price;
        int p = n;
        while (p > 0 && prices[p - 1] < price) {
            p--;
        }
        if (p >= 10) {
            return;
        }
        int m = n < 10 ? n + 1 : 10;
        enc.clear();
        enc.writeByte(p < d ? p : d);
        enc.writeByte(m);
        for (int r = 0; r < m; r++) {
            if (r == p) {
                wvar(enc, price);
                wvar(enc, b.payload.length);
                enc.write(b.payload);
            } else {
                int o = r < p ? r : r - 1;
                wvar(enc, prices[o]);
                wvar(enc, lens[o]);
                enc.write(v, offs[o], lens[o]);
            }
        }
        byte[] nv = enc.getCopyOfBuffer();
        if (d == 10) {
            if (dirtyCount == dirtyList.length) {
                Object key = getCurrentKey();
                flushAll();
                setCurrentKey(key);
            }
            dirtyList[dirtyCount++] = b.auction;
        }
        top.update(nv);
    }

    private static long readVarint(DataInputDeserializer d) throws IOException {
        long v = 0;
        int shift = 0;
        while (true) {
            int b = d.readUnsignedByte();
            v |= (long) (b & 0x7F) << shift;
            if (b < 0x80) {
                return v;
            }
            shift += 7;
        }
    }

    private static org.apache.flink.table.data.StringData readExtra(DataInputDeserializer d) throws IOException {
        int flag = d.readByte();
        if (flag < 0) {
            return null;
        }
        int len = (int) readVarint(d);
        byte[] u = new byte[len];
        if (flag == 0) {
            d.readFully(u);
        } else {
            int acc = 0, bits = 0;
            for (int k = 0; k < len; k++) {
                if (bits < 6) {
                    acc = (acc << 8) | d.readUnsignedByte();
                    bits += 8;
                }
                bits -= 6;
                u[k] = (byte) (0x40 | ((acc >>> bits) & 0x3F));
                acc &= (1 << bits) - 1;
            }
        }
        return org.apache.flink.table.data.StringData.fromBytes(u);
    }

    private static void skipStr(DataInputDeserializer d) throws IOException {
        int n = d.readInt();
        if (n > 0) {
            d.skipBytesToRead(n);
        }
    }

    /** Emits the changed ranks of an auction (upsert by auction, rank); the current key must be the auction. */
    private void flushLine(long auction, byte[] v) throws IOException {
        int n = parse(v);
        for (int r = v[0]; r < n; r++) {
            emit(auction, r, v, offs[r], lens[r], prices[r]);
        }
        byte[] c = v.clone();
        c[0] = 10;
        top.update(c);
    }

    private void flushAll() throws Exception {
        for (int k = 0; k < dirtyCount; k++) {
            long auction = dirtyList[k];
            setCurrentKey(auction);
            byte[] v = top.value();
            if (v != null && v[0] < 10) {
                flushLine(auction, v);
            }
        }
        dirtyCount = 0;
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        super.prepareSnapshotPreBarrier(checkpointId);
        flushAll();
    }

    private void emit(long auction, int r, byte[] v, int off, int len, long price) throws IOException {
        in.setBuffer(v, off, len);
        GenericRowData o = new GenericRowData(8);
        o.setField(0, auction);
        long ts = in.readLong();
        o.setField(1, readVarint(in));
        o.setField(2, price);
        in.readInt(); // byte length of the (channel, url) block
        o.setField(3, PreFilter.readStr(in));
        o.setField(4, PreFilter.readStr(in));
        o.setField(5, TimestampData.fromEpochMillis(ts));
        o.setField(6, readExtra(in));
        o.setField(7, (long) (r + 1));
        out.replace(o);
        output.collect(out);
    }

    @Override
    public void endInput() throws Exception {
        flushAll();
    }
}
