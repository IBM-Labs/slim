// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;

import java.io.IOException;
import java.util.Arrays;

/**
 * Per-auction top 10 by price (Stage 3 summary). Heap: open-addressing auction -> index, with 10 prices in rank
 * order, rank -> physical slot, count, and the payload of each slot ((channel, url) as an OwnedState dictionary
 * code); one OwnedState entry per auction. Output (upsert by auction, rank) is coalesced: an auction's changed
 * ranks are emitted at the next barrier, when the dirty list is full, or at the end of the input.
 */
final class Top10 extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Bid, RowData>, BoundedOneInput {

    // open addressing auction -> idx
    private transient long[] tabKeys;
    private transient int[] tabIdx;
    private transient int tabMask;
    // per idx
    private transient long[] keys;
    private transient long[] prices; // idx*10 + rank
    private transient byte[] slots;  // idx*10 + rank -> physical slot
    private transient byte[] counts;
    private transient int[] kgs;     // per idx: key group
    private static final int CC = 1 << 19;
    private transient long[] cKey;   // code cache: (key group, hash of the (channel, url) block)
    private transient long[] cCode;
    private transient byte[][] cBytes;
    private transient long[] eCode;  // decode cache: full code -> channel, url
    private transient org.apache.flink.table.data.StringData[] eCh;
    private transient org.apache.flink.table.data.StringData[] eUrl;
    private transient int size;
    private transient byte[][] pay;  // idx*10 + physical slot -> bidder, dateTime, code(channel+url), extra
    private transient byte[] dirtyMin; // per idx: lowest rank changed since last emission, 10 = clean
    private transient int[] dirtyList;
    private transient int dirtyCount;
    private transient StreamRecord<RowData> out;

    private transient OwnedState st;
    private transient DataInputDeserializer in;
    private transient DataInputDeserializer in2;
    private transient org.apache.flink.core.memory.DataOutputSerializer enc;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        tabKeys = new long[1 << 16];
        tabIdx = new int[1 << 16];
        Arrays.fill(tabIdx, -1);
        tabMask = (1 << 16) - 1;
        keys = new long[1 << 14];
        prices = new long[(1 << 14) * 10];
        slots = new byte[(1 << 14) * 10];
        counts = new byte[1 << 14];
        kgs = new int[1 << 14];
        cKey = new long[CC];
        cCode = new long[CC];
        cBytes = new byte[CC][];
        eCode = new long[CC];
        Arrays.fill(eCode, -1L);
        eCh = new org.apache.flink.table.data.StringData[CC];
        eUrl = new org.apache.flink.table.data.StringData[CC];
        pay = new byte[(1 << 14) * 10][];
        dirtyMin = new byte[1 << 14];
        Arrays.fill(dirtyMin, (byte) 10);
        in2 = new DataInputDeserializer();
        enc = new org.apache.flink.core.memory.DataOutputSerializer(256);
        dirtyList = new int[1 << 15];
        out = new StreamRecord<>(null);
        in = new DataInputDeserializer();
        st = OwnedState.create(this, "top10", new OwnedState.Codec() {
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                int i = find(id);
                if (i < 0) {
                    return false;
                }
                int n = counts[i];
                out.writeByte(n);
                for (int r = 0; r < n; r++) {
                    wvar(out, prices[i * 10 + r]);
                    byte[] pl = pay[i * 10 + slots[i * 10 + r]];
                    wvar(out, pl.length);
                    out.write(pl);
                }
                return true;
            }

            public void read(int kg, long part, long id, DataInputView v) throws IOException {
                int i = findOrAdd(id);
                kgs[i] = kg;
                int n = v.readByte();
                counts[i] = (byte) n;
                for (int r = 0; r < n; r++) {
                    prices[i * 10 + r] = rvar(v);
                    slots[i * 10 + r] = (byte) r;
                    byte[] pl = new byte[(int) rvar(v)];
                    v.readFully(pl);
                    pay[i * 10 + r] = pl;
                }
            }
        });
    }

    /** Varint of a non-negative-or-any long (prices, lengths) in the checkpointed entries. */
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

    private int find(long k) {
        int h = (int) PreFilter.mix(k) & tabMask;
        while (true) {
            int i = tabIdx[h];
            if (i < 0) {
                return -1;
            }
            if (tabKeys[h] == k) {
                return i;
            }
            h = (h + 1) & tabMask;
        }
    }

    private int findOrAdd(long k) {
        int h = (int) PreFilter.mix(k) & tabMask;
        while (true) {
            int i = tabIdx[h];
            if (i < 0) {
                break;
            }
            if (tabKeys[h] == k) {
                return i;
            }
            h = (h + 1) & tabMask;
        }
        int i = size++;
        if (i == keys.length) {
            int c = keys.length * 2;
            keys = Arrays.copyOf(keys, c);
            prices = Arrays.copyOf(prices, c * 10);
            slots = Arrays.copyOf(slots, c * 10);
            counts = Arrays.copyOf(counts, c);
            kgs = Arrays.copyOf(kgs, c);
            pay = Arrays.copyOf(pay, c * 10);
            int o = dirtyMin.length;
            dirtyMin = Arrays.copyOf(dirtyMin, c);
            Arrays.fill(dirtyMin, o, c, (byte) 10);
        }
        keys[i] = k;
        tabKeys[h] = k;
        tabIdx[h] = i;
        if (size * 2 > tabMask) {
            rehash();
        }
        return i;
    }

    private void rehash() {
        int cap = (tabMask + 1) * 2;
        long[] nk = new long[cap];
        int[] ni = new int[cap];
        Arrays.fill(ni, -1);
        int m = cap - 1;
        for (int i = 0; i < size; i++) {
            long k = keys[i];
            int h = (int) PreFilter.mix(k) & m;
            while (ni[h] >= 0) {
                h = (h + 1) & m;
            }
            nk[h] = k;
            ni[h] = i;
        }
        tabKeys = nk;
        tabIdx = ni;
        tabMask = m;
    }

    @Override
    public void processElement(StreamRecord<Bid> rec) throws Exception {
        Bid b = rec.getValue();
        int i = findOrAdd(b.auction);
        if (counts[i] == 0) {
            kgs[i] = st.currentKeyGroup();
        }
        int n = counts[i];
        int base = i * 10;
        long price = b.price;
        int p = n;
        while (p > 0 && prices[base + p - 1] < price) {
            p--;
        }
        if (p >= 10) {
            return;
        }
        byte slot;
        int last;
        if (n < 10) {
            slot = (byte) n;
            last = n;
            counts[i] = (byte) (n + 1);
        } else {
            slot = slots[base + 9];
            last = 9;
        }
        for (int r = last; r > p; r--) {
            prices[base + r] = prices[base + r - 1];
            slots[base + r] = slots[base + r - 1];
        }
        prices[base + p] = price;
        slots[base + p] = slot;
        pay[base + slot] = compact(b.payload, kgs[i]);
        st.changed(b.auction);
        if (dirtyMin[i] == 10) {
            if (dirtyCount == dirtyList.length) {
                flushAll();
            }
            dirtyList[dirtyCount++] = i;
        }
        if (p < dirtyMin[i]) {
            dirtyMin[i] = (byte) p;
        }
    }

    /**
     * Turns a pre-filter payload into the heap encoding: dateTime, bidder (varint), the dictionary code of (channel,
     * url) in this key's key group without its key-group bits (varint; (channel, url) takes about 10 K values), and
     * extra as the pre-filter encoded it (-1 for null, else a flag, its length and either its bytes (flag 0) or 6 bits
     * per byte (flag 1)). Codes are looked up through a verified cache in front of the OwnedState dictionary.
     */
    private byte[] compact(byte[] pl, int kg) throws IOException {
        in.setBuffer(pl);
        in.readLong();
        readVarint(in);
        int bidderEnd = in.getPosition();
        int len = in.readInt();
        int from = in.getPosition();
        long code = codeOf(pl, from, len, kg);
        int rest = from + len;
        enc.clear();
        enc.write(pl, 0, bidderEnd);
        varint(code & ((1L << 40) - 1));
        enc.write(pl, rest, pl.length - rest);
        return enc.getCopyOfBuffer();
    }

    private long codeOf(byte[] pl, int from, int len, int kg) {
        int h = 0x9747b28c;
        for (int k = from; k < from + len; k++) {
            h = 31 * h + pl[k];
        }
        long key = ((long) kg << 32) | (h & 0xFFFFFFFFL);
        int s = (int) PreFilter.mix(key) & (CC - 1);
        byte[] cb = cBytes[s];
        if (cb != null && cKey[s] == key && Arrays.equals(cb, 0, cb.length, pl, from, from + len)) {
            return cCode[s];
        }
        long code = st.code(new String(pl, from, len, java.nio.charset.StandardCharsets.ISO_8859_1));
        cKey[s] = key;
        cBytes[s] = Arrays.copyOfRange(pl, from, from + len);
        cCode[s] = code;
        return code;
    }

    private void varint(long v) throws IOException {
        while ((v & ~0x7FL) != 0) {
            enc.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        enc.writeByte((int) v);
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

    /** Emits the changed ranks of an auction (upsert by auction, rank). */
    private void flushLine(int i) throws IOException {
        long auction = keys[i];
        int base = i * 10;
        int n = counts[i];
        for (int r = dirtyMin[i]; r < n; r++) {
            emit(auction, kgs[i], r, pay[base + slots[base + r]], prices[base + r]);
        }
        dirtyMin[i] = 10;
    }

    private void flushAll() throws IOException {
        for (int k = 0; k < dirtyCount; k++) {
            int i = dirtyList[k];
            if (dirtyMin[i] < 10) {
                flushLine(i);
            }
        }
        dirtyCount = 0;
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        super.prepareSnapshotPreBarrier(checkpointId);
        flushAll();
    }

    private void emit(long auction, int kg, int r, byte[] pl, long price) throws IOException {
        in.setBuffer(pl);
        GenericRowData o = new GenericRowData(8);
        o.setField(0, auction);
        long ts = in.readLong();
        o.setField(1, readVarint(in));
        o.setField(2, price);
        long code = ((long) kg << 40) | readVarint(in);
        int s = (int) PreFilter.mix(code) & (CC - 1);
        if (eCode[s] != code) {
            in2.setBuffer(st.string(code).getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
            eCh[s] = PreFilter.readStr(in2);
            eUrl[s] = PreFilter.readStr(in2);
            eCode[s] = code;
        }
        o.setField(3, eCh[s]);
        o.setField(4, eUrl[s]);
        o.setField(5, TimestampData.fromEpochMillis(ts));
        o.setField(6, readExtra(in));
        o.setField(7, (long) (r + 1));
        out.replace(o);
        output.collect(out);
    }

    @Override
    public void snapshotState(StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        st.snapshot();
    }

    @Override
    public void endInput() throws Exception {
        flushAll();
    }
}
