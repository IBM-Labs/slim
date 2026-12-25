// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;

/**
 * Nexmark q19: per auction, the top 10 bids by price (DESC NULLS LAST, ties in arrival order), as an
 * upsert stream keyed by (auction, rank_number).
 *
 * <p>Plan: source -> {@link PreFilter} (chained; drops non-bids and bids that cannot enter the top 10,
 * projects a bid to (auction, encoded row)) -> keyBy auction -> {@link Rank} (one ValueState<byte[]>
 * per auction holding at most 10 encoded rows, sorted; upserts coalesced until the next checkpoint barrier).
 *
 * <p>Encoded row: flags(1: bit0 price null, bit1 dateTime null), bidder(8), price(8), dateTime(8),
 * then channel, url, extra, each as int length (-1 = null) and UTF-8 bytes.
 */
public final class Q19Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra", "rank_number"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar(), new BigIntType()});

    static String[] key() {
        return new String[] {"auction", "rank_number"};
    }

    static final int TOP = 10;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        TypeInformation<Tuple2<Long, byte[]>> bidType =
            Types.TUPLE(Types.LONG, PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);
        DataStream<RowData> rows = events
            .flatMap(new PreFilter()).returns(bidType).name("bid-prefilter")
            .keyBy(t -> t.f0, Types.LONG)
            .transform("rank", InternalTypeInfo.of(OUT), new Rank());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    // ---------------------------------------------------------------- encoding

    static final int OFF_PRICE = 9;

    static long price(byte[] b, int off) {
        return getLong(b, off + OFF_PRICE);
    }

    static boolean priceNull(byte[] b, int off) {
        return (b[off] & 1) != 0;
    }

    /** True if a row with (null?, price) ranks strictly before the row at off (ties: earlier wins). */
    static boolean before(boolean pn, long p, byte[] b, int off) {
        if (pn) {
            return false;
        }
        return priceNull(b, off) || p > price(b, off);
    }

    /** Length of the encoded row starting at off. */
    static int rowLen(byte[] b, int off) {
        int o = off + 25;
        for (int i = 0; i < 3; i++) {
            int tag = b[o++];
            if (tag == T_NULL) {
                continue;
            }
            int l = b[o++] & 0xff;
            if ((l & 0x80) != 0) {
                l = (l & 0x7f) | ((b[o++] & 0xff) << 7);
                if ((l & 0x4000) != 0) {
                    l = (l & 0x3fff) | ((b[o++] & 0xff) << 14);
                    if ((l & 0x200000) != 0) {
                        l = (l & 0x1fffff) | ((b[o++] & 0xff) << 21);
                    }
                }
            }
            o += tag == T_PACK6 ? (l * 6 + 7) >>> 3 : l;
        }
        return o - off;
    }

    // string tags: null, raw UTF-8, 6-bit packed chars in [0x40, 0x7f], raw UTF-8 after the nexmark URL prefix
    static final int T_NULL = 0, T_RAW = 1, T_PACK6 = 2, T_URL = 3;
    static final String URL_PREFIX = "https://www.nexmark.com/";
    static final int URL_LEN = URL_PREFIX.length();

    static boolean hasUrlPrefix(byte[] s) {
        if (s.length < URL_LEN) {
            return false;
        }
        for (int i = 0; i < URL_LEN; i++) {
            if (s[i] != URL_PREFIX.charAt(i)) {
                return false;
            }
        }
        return true;
    }

    /** Writes a 7-bit varint (len < 2^28). */
    static int putVar(byte[] b, int o, int v) {
        while ((v & ~0x7f) != 0) {
            b[o++] = (byte) ((v & 0x7f) | 0x80);
            v >>>= 7;
        }
        b[o++] = (byte) v;
        return o;
    }

    /** Upper bound of the encoded size of s. */
    static int maxEnc(byte[] s) {
        return s == null ? 1 : 1 + 5 + s.length;
    }

    static int putStr(byte[] b, int o, byte[] s, boolean url) {
        if (s == null) {
            b[o++] = T_NULL;
            return o;
        }
        boolean six = s.length > 0;
        for (byte c : s) {
            if ((c & 0xc0) != 0x40) {
                six = false;
                break;
            }
        }
        if (six) {
            b[o++] = T_PACK6;
            o = putVar(b, o, s.length);
            long acc = 0;
            int bits = 0;
            for (byte c : s) {
                acc = (acc << 6) | (c & 0x3f);
                bits += 6;
                if (bits >= 8) {
                    bits -= 8;
                    b[o++] = (byte) (acc >>> bits);
                }
            }
            if (bits > 0) {
                b[o++] = (byte) (acc << (8 - bits));
            }
            return o;
        }
        int from = 0;
        if (url && hasUrlPrefix(s)) {
            from = URL_LEN;
            b[o++] = T_URL;
        } else {
            b[o++] = T_RAW;
        }
        o = putVar(b, o, s.length - from);
        System.arraycopy(s, from, b, o, s.length - from);
        return o + s.length - from;
    }

    /** Decodes the string at b[o] into StringData (null for a null string) and stores its end in pos[0]. */
    static StringData getStr(byte[] b, int o, int[] pos) {
        int tag = b[o++];
        if (tag == T_NULL) {
            pos[0] = o;
            return null;
        }
        int l = 0;
        int shift = 0;
        int c;
        do {
            c = b[o++] & 0xff;
            l |= (c & 0x7f) << shift;
            shift += 7;
        } while ((c & 0x80) != 0);
        if (tag == T_RAW) {
            pos[0] = o + l;
            return StringData.fromBytes(b, o, l);
        }
        if (tag == T_URL) {
            byte[] s = new byte[URL_LEN + l];
            for (int i = 0; i < URL_LEN; i++) {
                s[i] = (byte) URL_PREFIX.charAt(i);
            }
            System.arraycopy(b, o, s, URL_LEN, l);
            pos[0] = o + l;
            return StringData.fromBytes(s);
        }
        byte[] s = new byte[l];
        long acc = 0;
        int bits = 0;
        for (int i = 0; i < l; i++) {
            if (bits < 6) {
                acc = (acc << 8) | (b[o++] & 0xff);
                bits += 8;
            }
            bits -= 6;
            s[i] = (byte) (0x40 | ((acc >>> bits) & 0x3f));
        }
        pos[0] = o;
        return StringData.fromBytes(s);
    }

    static long getLong(byte[] b, int o) {
        return ((long) (b[o] & 0xff) << 56) | ((long) (b[o + 1] & 0xff) << 48) | ((long) (b[o + 2] & 0xff) << 40)
            | ((long) (b[o + 3] & 0xff) << 32) | ((long) (b[o + 4] & 0xff) << 24) | ((b[o + 5] & 0xff) << 16)
            | ((b[o + 6] & 0xff) << 8) | (b[o + 7] & 0xff);
    }

    static void putLong(byte[] b, int o, long v) {
        for (int i = 7; i >= 0; i--) {
            b[o + i] = (byte) v;
            v >>>= 8;
        }
    }

    static int getInt(byte[] b, int o) {
        return ((b[o] & 0xff) << 24) | ((b[o + 1] & 0xff) << 16) | ((b[o + 2] & 0xff) << 8) | (b[o + 3] & 0xff);
    }

    static void putInt(byte[] b, int o, int v) {
        b[o] = (byte) (v >>> 24);
        b[o + 1] = (byte) (v >>> 16);
        b[o + 2] = (byte) (v >>> 8);
        b[o + 3] = (byte) v;
    }

    static byte[] utf8(RowData r, int i) {
        if (r.isNullAt(i)) {
            return null;
        }
        return r.getString(i).toBytes();
    }

    static byte[] encode(RowData bid, byte[] scratch) {
        byte[] ch = utf8(bid, Plumbing.B_CHANNEL);
        byte[] url = utf8(bid, Plumbing.B_URL);
        byte[] ex = utf8(bid, Plumbing.B_EXTRA);
        int max = 25 + maxEnc(ch) + maxEnc(url) + maxEnc(ex);
        byte[] b = max <= scratch.length ? scratch : new byte[max];
        int flags = 0;
        long price = 0, dt = 0, bidder = 0;
        if (bid.isNullAt(Plumbing.B_PRICE)) {
            flags |= 1;
        } else {
            price = bid.getLong(Plumbing.B_PRICE);
        }
        if (bid.isNullAt(Plumbing.B_DATE_TIME)) {
            flags |= 2;
        } else {
            dt = bid.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        }
        if (bid.isNullAt(Plumbing.B_BIDDER)) {
            flags |= 4;
        } else {
            bidder = bid.getLong(Plumbing.B_BIDDER);
        }
        b[0] = (byte) flags;
        putLong(b, 1, bidder);
        putLong(b, 9, price);
        putLong(b, 17, dt);
        int o = putStr(b, 25, ch, false);
        o = putStr(b, o, url, true);
        o = putStr(b, o, ex, false);
        return Arrays.copyOf(b, o);
    }

    // ---------------------------------------------------------------- pre-filter

    /**
     * Keeps, per auction seen by this subtask, the 10 highest prices it forwarded. A bid whose price is
     * not above the local 10th price cannot enter the global top 10: those 10 rows reach the rank
     * operator earlier over the same FIFO channel and rank before it (ties: earlier wins). The table is a
     * cache: losing it (restore, reset when full) only forwards more bids, so it is not checkpointed.
     */
    static final class PreFilter extends RichFlatMapFunction<RowData, Tuple2<Long, byte[]>> {
        private static final int CAP = 1 << 21;
        private static final int MAX_FILL = CAP / 4 * 3;
        private long[] keys;
        private boolean[] used;
        private byte[] count;
        private long[] prices;
        private int size;
        private final Tuple2<Long, byte[]> out = new Tuple2<>();
        private final byte[] scratch = new byte[4096];

        @Override
        public void open(OpenContext ctx) {
            keys = new long[CAP];
            used = new boolean[CAP];
            count = new byte[CAP];
            prices = new long[CAP * TOP];
        }

        @Override
        public void flatMap(RowData ev, Collector<Tuple2<Long, byte[]>> c) {
            if (ev.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData bid = ev.getRow(Plumbing.BID_ROW, 7);
            long auction = bid.getLong(Plumbing.B_AUCTION);
            if (!bid.isNullAt(Plumbing.B_PRICE)) {
                long p = bid.getLong(Plumbing.B_PRICE);
                int s = slot(auction);
                int n = count[s];
                int base = s * TOP;
                if (n == TOP && p <= prices[base + TOP - 1]) {
                    return;
                }
                int i = n == TOP ? TOP - 1 : n;
                while (i > 0 && prices[base + i - 1] < p) {
                    prices[base + i] = prices[base + i - 1];
                    i--;
                }
                prices[base + i] = p;
                if (n < TOP) {
                    count[s] = (byte) (n + 1);
                }
            }
            out.f0 = auction;
            out.f1 = encode(bid, scratch);
            c.collect(out);
        }

        private int slot(long k) {
            if (size >= MAX_FILL) {
                Arrays.fill(used, false);
                Arrays.fill(count, (byte) 0);
                size = 0;
            }
            int m = CAP - 1;
            int h = (int) (mix(k) & m);
            while (used[h]) {
                if (keys[h] == k) {
                    return h;
                }
                h = (h + 1) & m;
            }
            used[h] = true;
            keys[h] = k;
            count[h] = 0;
            size++;
            return h;
        }

    }

    // ---------------------------------------------------------------- rank

    /**
     * Per auction, on the heap: a byte[] holding count(1) then up to 10 encoded rows in rank order, in an
     * open-addressing map auction -> buffer, checkpointed through {@link OwnedState} as entry (0, auction).
     * A bid that does not enter the top 10 neither changes state nor emits; one that does replaces the
     * buffer, marks the entry and records the first changed rank; the changed ranks are emitted as upserts at the
     * next checkpoint barrier or the end of input (one row per changed (auction, rank), not one per bid).
     */
    static final class Rank extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple2<Long, byte[]>, RowData>, BoundedOneInput {
        /** Auctions whose buffer has ranks not yet emitted (buffer byte 1 = first such rank, TOP = clean). */
        private transient long[] dirty;
        private transient int nDirty;
        private transient long[] keys;
        private transient byte[][] vals;
        private transient int size;
        private transient OwnedState st;
        private final int[] offs = new int[TOP + 1];
        private final int[] pos = new int[1];
        private transient StreamRecord<RowData> rec;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            keys = new long[1 << 20];
            vals = new byte[1 << 20][];
            dirty = new long[1 << 16];
            nDirty = 0;
            size = 0;
            rec = new StreamRecord<>(null);
            st = OwnedState.create(this, "top10", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    byte[] v = get(id);
                    if (v == null) {
                        return false;
                    }
                    out.writeInt(v.length);
                    out.write(v);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    byte[] v = new byte[in.readInt()];
                    in.readFully(v);
                    put(id, v);
                }
            });
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            flush();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void endInput() {
            flush();
        }

        @Override
        public void finish() throws Exception {
            flush();
            super.finish();
        }

        /** Emits, per dirty auction, the upserts of every rank that changed since the last flush. */
        private void flush() {
            for (int d = 0; d < nDirty; d++) {
                long auction = dirty[d];
                byte[] b = get(auction);
                int n = b[0];
                int from = b[1];
                int q = 2;
                for (int k = 0; k < n; k++) {
                    int len = rowLen(b, q);
                    if (k >= from) {
                        output.collect(rec.replace(toRow(auction, b, q, k + 1)));
                    }
                    q += len;
                }
                b[1] = TOP;
            }
            nDirty = 0;
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        private int slotOf(long k) {
            int m = keys.length - 1;
            int h = (int) (mix(k) & m);
            while (vals[h] != null && keys[h] != k) {
                h = (h + 1) & m;
            }
            return h;
        }

        byte[] get(long k) {
            return vals[slotOf(k)];
        }

        void put(long k, byte[] v) {
            int h = slotOf(k);
            if (vals[h] == null) {
                if (++size > keys.length / 10 * 6) {
                    grow();
                    h = slotOf(k);
                }
                keys[h] = k;
            }
            vals[h] = v;
        }

        private void grow() {
            long[] ok = keys;
            byte[][] ov = vals;
            keys = new long[ok.length * 2];
            vals = new byte[ok.length * 2][];
            for (int i = 0; i < ok.length; i++) {
                if (ov[i] != null) {
                    int h = slotOf(ok[i]);
                    keys[h] = ok[i];
                    vals[h] = ov[i];
                }
            }
        }

        @Override
        public void processElement(StreamRecord<Tuple2<Long, byte[]>> r) throws Exception {
            Tuple2<Long, byte[]> in = r.getValue();
            long auction = in.f0;
            byte[] row = in.f1;
            boolean pn = priceNull(row, 0);
            long p = price(row, 0);
            int h = slotOf(auction);
            byte[] cur = vals[h];
            int n = cur == null ? 0 : cur[0];
            int o = 2;
            int at = n;
            for (int i = 0; i < n; i++) {
                offs[i] = o;
                if (at == n && before(pn, p, cur, o)) {
                    at = i;
                }
                o += rowLen(cur, o);
            }
            offs[n] = o;
            if (at >= TOP) {
                return;
            }
            int keep = Math.min(n, TOP - 1);
            int keptEnd = offs[keep];
            byte[] nb = new byte[keptEnd + row.length];
            int nn = keep + 1;
            nb[0] = (byte) nn;
            int df = cur == null ? TOP : cur[1];
            if (df == TOP) {
                if (nDirty == dirty.length) {
                    dirty = Arrays.copyOf(dirty, nDirty * 2);
                }
                dirty[nDirty++] = auction;
            }
            nb[1] = (byte) Math.min(df, at);
            int split = offs[at];
            if (cur != null) {
                System.arraycopy(cur, 2, nb, 2, split - 2);
                System.arraycopy(cur, split, nb, split + row.length, keptEnd - split);
                vals[h] = nb;
            } else {
                put(auction, nb);
            }
            st.changed(0, auction);
            System.arraycopy(row, 0, nb, split, row.length);
        }

        private GenericRowData toRow(long auction, byte[] b, int off, long rank) {
            GenericRowData g = new GenericRowData(8);
            int flags = b[off];
            g.setField(0, auction);
            g.setField(1, (flags & 4) != 0 ? null : getLong(b, off + 1));
            g.setField(2, (flags & 1) != 0 ? null : getLong(b, off + 9));
            g.setField(5, (flags & 2) != 0 ? null : TimestampData.fromEpochMillis(getLong(b, off + 17)));
            int o = off + 25;
            g.setField(3, getStr(b, o, pos));
            g.setField(4, getStr(b, pos[0], pos));
            g.setField(6, getStr(b, pos[0], pos));
            g.setField(7, rank);
            return g;
        }
    }

    static long mix(long z) {
        z = (z ^ (z >>> 33)) * 0xff51afd7ed558ccdL;
        z = (z ^ (z >>> 33)) * 0xc4ceb9fe1a85ec53L;
        return z ^ (z >>> 33);
    }
}
