// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q19 (see q19.sql): per auction, the top 10 bids by price DESC (nulls last, ties in
 * arrival order), upsert keyed by (auction, rank_number).
 *
 * <p>Stage 1 (chained to the source): bids only, encoded into the compact row bytes that the
 * state keeps. A per-subtask, direct-mapped cache of the top 10 prices this subtask has forwarded
 * per auction drops a bid that 10 earlier forwarded bids of its auction already beat: those 10
 * reached the ranking operator before it on the same channel, so it ranks 11 or lower. The cache
 * is a pure optimization (losing it, e.g. on restore or slot collision, only forwards more bids).
 *
 * <p>Stage 2 (keyed by auction): one {@code ValueState<byte[]>} per auction holding the Stage-3
 * summary, the current top-10 rows in rank order (Stage-4 layout).
 */
public final class Q19Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra", "rank_number"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar(), new BigIntType()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events
            .flatMap(new PreFilter()).returns(PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO)
            .name("bids-prefilter")
            .keyBy(new AuctionKey())
            .transform("rank_top10", InternalTypeInfo.of(OUT), new Top10Op());

        Plumbing.sink(rows, OUT, new String[] {"auction", "rank_number"}, a);
        env.execute(a.get("job-name"));
    }

    // ---- encoding ----------------------------------------------------------------------------
    // shuffle record: [auction 8][row]
    // row: [len int (bytes after this field)][flags 1][price 8][bidder 8][ts 8][str channel][str url][str extra]
        // flags: 1 price null, 2 bidder null, 4 ts null, 8 auction null
    static final int F_PRICE_NULL = 1, F_BIDDER_NULL = 2, F_TS_NULL = 4, F_AUCTION_NULL = 8;
    static final int ROW_PRICE = 5, ROW_BIDDER = 13, ROW_TS = 21, ROW_STR = 29;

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

    // str: [mode 1][payload]; mode 0 null; 1 raw: [var len][utf8];
    // 2 url: [var mid][mid][var rest][rest] for URL_PRE + mid + URL_MID + rest;
    // 3 packed: [var nchars][6 bits per char, c - 64], for chars all in [64, 128)
    static final String URL_PRE = "https://www.nexmark.com/";
    static final String URL_MID = "/item.htm?query=1";

    static int putVar(byte[] b, int o, int v) {
        while ((v & ~0x7f) != 0) {
            b[o++] = (byte) ((v & 0x7f) | 0x80);
            v >>>= 7;
        }
        b[o++] = (byte) v;
        return o;
    }

    static int varLen(int v) {
        int n = 1;
        while ((v & ~0x7f) != 0) {
            n++;
            v >>>= 7;
        }
        return n;
    }

    /** Reads a varint at pos[0], advancing it. */
    static int getVar(byte[] b, int[] pos) {
        int o = pos[0];
        int v = 0;
        int sh = 0;
        while (true) {
            int x = b[o++];
            v |= (x & 0x7f) << sh;
            if ((x & 0x80) == 0) {
                break;
            }
            sh += 7;
        }
        pos[0] = o;
        return v;
    }

    static int indexOf(byte[] s, int from, String pat) {
        outer:
        for (int i = from; i + pat.length() <= s.length; i++) {
            for (int j = 0; j < pat.length(); j++) {
                if (s[i + j] != pat.charAt(j)) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    static boolean startsWith(byte[] s, String pat) {
        if (s.length < pat.length()) {
            return false;
        }
        for (int j = 0; j < pat.length(); j++) {
            if (s[j] != pat.charAt(j)) {
                return false;
            }
        }
        return true;
    }

    static void putAscii(byte[] b, int o, String s) {
        for (int i = 0; i < s.length(); i++) {
            b[o + i] = (byte) s.charAt(i);
        }
    }

    static boolean packable(byte[] s) {
        for (byte c : s) {
            if (c < 64) {
                return false; // also rejects non-ASCII (negative bytes)
            }
        }
        return true;
    }

    /** Encoded size of a string (see putStr). */
    static int strLen(byte[] s) {
        if (s == null) {
            return 1;
        }
        if (startsWith(s, URL_PRE)) {
            int m = indexOf(s, URL_PRE.length(), URL_MID);
            if (m >= 0) {
                int mid = m - URL_PRE.length();
                int rest = s.length - m - URL_MID.length();
                return 1 + varLen(mid) + mid + varLen(rest) + rest;
            }
        }
        if (packable(s)) {
            return 1 + varLen(s.length) + (s.length * 6 + 7) / 8;
        }
        return 1 + varLen(s.length) + s.length;
    }

    static int putStr(byte[] b, int o, byte[] s) {
        if (s == null) {
            b[o] = 0;
            return o + 1;
        }
        if (startsWith(s, URL_PRE)) {
            int m = indexOf(s, URL_PRE.length(), URL_MID);
            if (m >= 0) {
                int mid = m - URL_PRE.length();
                int rs = m + URL_MID.length();
                int rest = s.length - rs;
                b[o++] = 2;
                o = putVar(b, o, mid);
                System.arraycopy(s, URL_PRE.length(), b, o, mid);
                o += mid;
                o = putVar(b, o, rest);
                System.arraycopy(s, rs, b, o, rest);
                return o + rest;
            }
        }
        if (packable(s)) {
            b[o++] = 3;
            o = putVar(b, o, s.length);
            int acc = 0;
            int bits = 0;
            for (byte c : s) {
                acc = (acc << 6) | (c - 64);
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
        b[o++] = 1;
        o = putVar(b, o, s.length);
        System.arraycopy(s, 0, b, o, s.length);
        return o + s.length;
    }

    /** Decodes the string at pos[0] (advancing it); null for a null string. */
    static StringData getStr(byte[] b, int[] pos) {
        int mode = b[pos[0]++];
        if (mode == 0) {
            return null;
        }
        if (mode == 1) {
            int len = getVar(b, pos);
            StringData r = StringData.fromBytes(b, pos[0], len);
            pos[0] += len;
            return r;
        }
        if (mode == 2) {
            int mid = getVar(b, pos);
            int mo = pos[0];
            pos[0] += mid;
            int rest = getVar(b, pos);
            int ro = pos[0];
            pos[0] += rest;
            byte[] s = new byte[URL_PRE.length() + mid + URL_MID.length() + rest];
            putAscii(s, 0, URL_PRE);
            System.arraycopy(b, mo, s, URL_PRE.length(), mid);
            putAscii(s, URL_PRE.length() + mid, URL_MID);
            System.arraycopy(b, ro, s, URL_PRE.length() + mid + URL_MID.length(), rest);
            return StringData.fromBytes(s);
        }
        int n = getVar(b, pos);
        byte[] s = new byte[n];
        int o = pos[0];
        int acc = 0;
        int bits = 0;
        for (int i = 0; i < n; i++) {
            if (bits < 6) {
                acc = (acc << 8) | (b[o++] & 0xff);
                bits += 8;
            }
            bits -= 6;
            s[i] = (byte) (((acc >>> bits) & 0x3f) + 64);
        }
        pos[0] += (n * 6 + 7) / 8;
        return StringData.fromBytes(s);
    }

    /** Rank comparison: does a row with (null?, price) a rank strictly before row (null2?, price2)? */
    static boolean beats(boolean nul, long p, boolean nul2, long p2) {
        return !nul && (nul2 || p > p2);
    }

    // ---- stage 1 -----------------------------------------------------------------------------
    static final class PreFilter extends RichFlatMapFunction<RowData, byte[]> {
        private static final int SLOTS = 1 << 19;
        private static final int MASK = SLOTS - 1;
        private transient long[] ids;
        private transient long[] prices; // per slot 10 prices DESC; Long.MIN_VALUE stands for null
        private transient byte[] counts;

        @Override
        public void open(OpenContext ctx) {
            ids = new long[SLOTS];
            prices = new long[SLOTS * 10];
            counts = new byte[SLOTS];
        }

        @Override
        public void flatMap(RowData ev, Collector<byte[]> out) {
            if (ev.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = ev.getRow(Plumbing.BID_ROW, 7);
            int flags = 0;
            long auction = 0;
            if (b.isNullAt(Plumbing.B_AUCTION)) {
                flags |= F_AUCTION_NULL;
            } else {
                auction = b.getLong(Plumbing.B_AUCTION);
            }
            boolean pNull = b.isNullAt(Plumbing.B_PRICE);
            long price = pNull ? 0 : b.getLong(Plumbing.B_PRICE);

            if ((flags & F_AUCTION_NULL) == 0) {
                int s = (int) (auction & MASK);
                int base = s * 10;
                int n;
                if (ids[s] != auction || counts[s] == 0) {
                    ids[s] = auction;
                    counts[s] = 0;
                }
                n = counts[s];
                if (n == 10) {
                    long min = prices[base + 9];
                    if (pNull || (min != Long.MIN_VALUE && price <= min)) {
                        return; // 10 earlier forwarded bids rank before it
                    }
                }
                long key = pNull ? Long.MIN_VALUE : price;
                int pos = n;
                if (!pNull) {
                    while (pos > 0 && (prices[base + pos - 1] == Long.MIN_VALUE || prices[base + pos - 1] < key)) {
                        pos--;
                    }
                }
                if (pos < 10) {
                    int last = Math.min(n, 9);
                    for (int i = last; i > pos; i--) {
                        prices[base + i] = prices[base + i - 1];
                    }
                    prices[base + pos] = key;
                    if (n < 10) {
                        counts[s] = (byte) (n + 1);
                    }
                }
            }

            if (pNull) {
                flags |= F_PRICE_NULL;
            }
            long bidder = 0;
            if (b.isNullAt(Plumbing.B_BIDDER)) {
                flags |= F_BIDDER_NULL;
            } else {
                bidder = b.getLong(Plumbing.B_BIDDER);
            }
            long ts = 0;
            if (b.isNullAt(Plumbing.B_DATE_TIME)) {
                flags |= F_TS_NULL;
            } else {
                ts = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            }
            byte[] ch = b.isNullAt(Plumbing.B_CHANNEL) ? null : b.getString(Plumbing.B_CHANNEL).toBytes();
            byte[] url = b.isNullAt(Plumbing.B_URL) ? null : b.getString(Plumbing.B_URL).toBytes();
            byte[] ex = b.isNullAt(Plumbing.B_EXTRA) ? null : b.getString(Plumbing.B_EXTRA).toBytes();
            int rowLen = ROW_STR + strLen(ch) + strLen(url) + strLen(ex);
            byte[] r = new byte[8 + rowLen];
            putLong(r, 0, auction);
            int o = 8;
            putInt(r, o, rowLen - 4);
            r[o + 4] = (byte) flags;
            putLong(r, o + ROW_PRICE, price);
            putLong(r, o + ROW_BIDDER, bidder);
            putLong(r, o + ROW_TS, ts);
            int p = putStr(r, o + ROW_STR, ch);
            p = putStr(r, p, url);
            putStr(r, p, ex);
            out.collect(r);
        }
    }

    static final class AuctionKey implements KeySelector<byte[], Long> {
        @Override
        public Long getKey(byte[] r) {
            return (r[12] & F_AUCTION_NULL) != 0 ? Long.MIN_VALUE : getLong(r, 0);
        }
    }


    /**
     * rank_top10 with a write-back, direct-mapped heap cache of recent auctions' values in front of the
     * managed {@code ValueState<byte[]>} (same value layout as {@link Top10}). A bid touches only the cache;
     * an entry's value is written to managed state and its changed ranks are emitted (upsert) when the entry
     * is evicted, before every checkpoint barrier and at the end of input. So at every snapshot the cache
     * holds nothing that is not in managed state and already emitted.
     */
    static final class Top10Op extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<byte[], RowData> {
        private static final int SLOTS = 1 << 13;
        private static final int MASK = SLOTS - 1;
        private transient ValueState<byte[]> top;
        private transient long[] keys;
        private transient byte[][] vals;
        private transient byte[] dirtyFrom; // 0: no pending output, else first changed rank (1..10)
        private transient boolean[] unstored; // value newer than the ValueState (held in OwnedState)
        private transient java.util.HashMap<Long, byte[]> restored; // restored entries not yet in the cache
        // auctions that have a value in the ValueState: per (key group, id >>> CHUNK_BITS) a bitset, checkpointed
        // through OwnedState as part PART_STORED; a cache miss whose bit is clear skips the RocksDB lookup
        private static final int CHUNK_BITS = 12;
        private static final long PART_STORED = 1;
        private transient java.util.HashMap<Long, long[]> stored;
        private transient int[] dirtyList;
        private transient int nDirty;
        private transient OwnedState st;
        private transient StreamRecord<RowData> outRec;
        private final int[] offs = new int[11];
        private final byte[] EMPTY = new byte[] {0};

        private static int slot(long key) {
            return (int) (key ^ (key >>> 32)) & MASK;
        }

        @Override
        public void initializeState(org.apache.flink.runtime.state.StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            keys = new long[SLOTS];
            vals = new byte[SLOTS][];
            dirtyFrom = new byte[SLOTS];
            unstored = new boolean[SLOTS];
            restored = new java.util.HashMap<>();
            stored = new java.util.HashMap<>();
            dirtyList = new int[SLOTS];
            st = OwnedState.create(this, "top10_unstored", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, org.apache.flink.core.memory.DataOutputView out)
                    throws java.io.IOException {
                    if (part == PART_STORED) {
                        long[] bits = stored.get(((long) kg << 48) | id);
                        if (bits == null) {
                            return false;
                        }
                        for (long w : bits) {
                            out.writeLong(w);
                        }
                        return true;
                    }
                    int s = slot(id);
                    byte[] v = null;
                    if (vals[s] != null && keys[s] == id && unstored[s]) {
                        v = vals[s];
                    } else {
                        v = restored.get(id);
                    }
                    if (v == null) {
                        return false;
                    }
                    out.writeInt(v.length);
                    out.write(v);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, org.apache.flink.core.memory.DataInputView in)
                    throws java.io.IOException {
                    if (part == PART_STORED) {
                        long[] bits = new long[1 << (CHUNK_BITS - 6)];
                        for (int i = 0; i < bits.length; i++) {
                            bits[i] = in.readLong();
                        }
                        stored.put(((long) kg << 48) | id, bits);
                        return;
                    }
                    byte[] v = new byte[in.readInt()];
                    in.readFully(v);
                    restored.put(id, v);
                }
            });
        }

        @Override
        public void open() throws Exception {
            super.open();
            top = getRuntimeContext().getState(new ValueStateDescriptor<>("top10",
                PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
            outRec = new StreamRecord<>(null);
        }

        @Override
        public void processElement(StreamRecord<byte[]> rec) throws Exception {
            byte[] in = rec.getValue();
            long key = (in[12] & F_AUCTION_NULL) != 0 ? Long.MIN_VALUE : getLong(in, 0);
            int s = slot(key);
            byte[] cur;
            if (vals[s] != null && keys[s] == key) {
                cur = vals[s];
            } else {
                if (vals[s] != null) {
                    evict(s);
                }
                boolean un = false;
                cur = restored.isEmpty() ? null : restored.remove(key);
                if (cur != null) {
                    un = true;
                } else {
                    cur = mayBeStored(st.currentKeyGroup(), key) ? top.value() : null;
                    if (cur == null) {
                        cur = EMPTY;
                    }
                }
                keys[s] = key;
                vals[s] = cur;
                unstored[s] = un;
            }
            boolean nNull = (in[12] & F_PRICE_NULL) != 0;
            long nPrice = getLong(in, 8 + ROW_PRICE);
            int n = cur[0];
            int o = 1;
            for (int i = 0; i < n; i++) {
                offs[i] = o;
                o += 4 + getInt(cur, o);
            }
            offs[n] = o;
            int pos = n;
            while (pos > 0) {
                int ro = offs[pos - 1];
                if (!beats(nNull, nPrice, (cur[ro + 4] & F_PRICE_NULL) != 0, getLong(cur, ro + ROW_PRICE))) {
                    break;
                }
                pos--;
            }
            if (pos >= 10) {
                return;
            }
            int inLen = in.length - 8;
            int keep = Math.min(n, 9);
            int headEnd = offs[pos];
            int tailEnd = offs[keep];
            byte[] nv = new byte[headEnd + inLen + (tailEnd - headEnd)];
            nv[0] = (byte) (keep + 1);
            System.arraycopy(cur, 1, nv, 1, headEnd - 1);
            System.arraycopy(in, 8, nv, headEnd, inLen);
            System.arraycopy(cur, headEnd, nv, headEnd + inLen, tailEnd - headEnd);
            vals[s] = nv;
            unstored[s] = true;
            st.changed(0, key);
            int d = dirtyFrom[s];
            if (d == 0) {
                if (nDirty == dirtyList.length) {
                    dirtyList = java.util.Arrays.copyOf(dirtyList, nDirty * 2);
                }
                dirtyList[nDirty++] = s;
                dirtyFrom[s] = (byte) (pos + 1);
            } else if (pos + 1 < d) {
                dirtyFrom[s] = (byte) (pos + 1);
            }
        }

        private static boolean dense(long id) {
            return id >= 0 && id < (1L << 60);
        }

        /** False only if the auction certainly has no value in the ValueState. */
        private boolean mayBeStored(int kg, long id) {
            if (!dense(id)) {
                return true;
            }
            long[] bits = stored.get(((long) kg << 48) | (id >>> CHUNK_BITS));
            if (bits == null) {
                return false;
            }
            int b = (int) (id & ((1 << CHUNK_BITS) - 1));
            return (bits[b >>> 6] & (1L << b)) != 0;
        }

        private void markStored(int kg, long id) {
            if (!dense(id)) {
                return;
            }
            long chunk = id >>> CHUNK_BITS;
            long mk = ((long) kg << 48) | chunk;
            long[] bits = stored.get(mk);
            if (bits == null) {
                bits = new long[1 << (CHUNK_BITS - 6)];
                stored.put(mk, bits);
            }
            int b = (int) (id & ((1 << CHUNK_BITS) - 1));
            long m = 1L << b;
            if ((bits[b >>> 6] & m) == 0) {
                bits[b >>> 6] |= m;
                st.changedIn(kg, PART_STORED, chunk);
            }
        }

        /** Moves slot s out of the cache: emits its pending ranks and writes its value to the ValueState. */
        private void evict(int s) throws Exception {
            if (dirtyFrom[s] != 0) {
                emit(s);
            }
            if (unstored[s]) {
                long other = keys[s];
                Object prev = getCurrentKey();
                setCurrentKey(other);
                top.update(vals[s]);
                setCurrentKey(prev);
                unstored[s] = false;
                vals[s] = null;
                int kg = st.keyGroupOf(other);
                st.changedIn(kg, 0, other);
                markStored(kg, other);
            }
            vals[s] = null;
        }

        private void emit(int s) {
            long key = keys[s];
            byte[] v = vals[s];
            Long auction = key == Long.MIN_VALUE ? null : key;
            int n = v[0];
            int o = 1;
            int from = dirtyFrom[s];
            for (int rank = 1; rank <= n; rank++) {
                if (rank >= from) {
                    output.collect(outRec.replace(Top10.toRow(v, o, auction, rank)));
                }
                o += 4 + getInt(v, o);
            }
            dirtyFrom[s] = 0;
        }

        private void emitAll() {
            for (int i = 0; i < nDirty; i++) {
                int s = dirtyList[i];
                if (dirtyFrom[s] != 0 && vals[s] != null) {
                    emit(s);
                }
            }
            nDirty = 0;
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            super.prepareSnapshotPreBarrier(checkpointId);
            emitAll();
        }

        @Override
        public void snapshotState(org.apache.flink.runtime.state.StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void finish() throws Exception {
            emitAll();
            super.finish();
        }
    }

    // ---- stage 2 -----------------------------------------------------------------------------
    /** State value: [count 1][row]...[row], rows in rank order. */
    static final class Top10 extends KeyedProcessFunction<Long, byte[], RowData> {
        private transient ValueState<byte[]> top;
        private final int[] offs = new int[11];

        @Override
        public void open(OpenContext ctx) {
            top = getRuntimeContext().getState(new ValueStateDescriptor<>("top10",
                PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
        }

        @Override
        public void processElement(byte[] in, Context ctx, Collector<RowData> out) throws Exception {
            int inRow = 8;
            int inLen = in.length - 8;
            boolean nNull = (in[inRow + 4] & F_PRICE_NULL) != 0;
            long nPrice = getLong(in, inRow + ROW_PRICE);
            byte[] cur = top.value();
            int n = cur == null ? 0 : cur[0];
            int pos = n;
            if (cur != null) {
                int o = 1;
                for (int i = 0; i < n; i++) {
                    offs[i] = o;
                    o += 4 + getInt(cur, o);
                }
                offs[n] = o;
                // insert after every row that it does not beat
                while (pos > 0) {
                    int ro = offs[pos - 1];
                    if (!beats(nNull, nPrice, (cur[ro + 4] & F_PRICE_NULL) != 0, getLong(cur, ro + ROW_PRICE))) {
                        break;
                    }
                    pos--;
                }
            } else {
                offs[0] = 1;
            }
            if (pos >= 10) {
                return; // ranks 11 or lower, now and forever
            }
            int keep = Math.min(n, 9); // rows kept from the old value
            int headEnd = offs[pos];
            int tailEnd = offs[keep];
            int size = 1 + (headEnd - 1) + inLen + (keep > pos ? tailEnd - headEnd : 0);
            byte[] nv = new byte[size];
            nv[0] = (byte) (keep + 1);
            if (cur != null) {
                System.arraycopy(cur, 1, nv, 1, headEnd - 1);
            }
            System.arraycopy(in, inRow, nv, headEnd, inLen);
            if (keep > pos) {
                System.arraycopy(cur, headEnd, nv, headEnd + inLen, tailEnd - headEnd);
            }
            top.update(nv);

            boolean aNull = (in[12] & F_AUCTION_NULL) != 0;
            Long auction = aNull ? null : getLong(in, 0);
            int o = headEnd;
            for (int rank = pos + 1; rank <= keep + 1; rank++) {
                out.collect(toRow(nv, o, auction, rank));
                o += 4 + getInt(nv, o);
            }
        }

        static RowData toRow(byte[] v, int o, Long auction, int rank) {
            int flags = v[o + 4];
            GenericRowData r = new GenericRowData(8);
            r.setField(0, auction);
            r.setField(1, (flags & F_BIDDER_NULL) != 0 ? null : getLong(v, o + ROW_BIDDER));
            r.setField(2, (flags & F_PRICE_NULL) != 0 ? null : getLong(v, o + ROW_PRICE));
            int[] p = {o + ROW_STR};
            r.setField(3, getStr(v, p));
            r.setField(4, getStr(v, p));
            r.setField(6, getStr(v, p));
            r.setField(5, (flags & F_TS_NULL) != 0 ? null : TimestampData.fromEpochMillis(getLong(v, o + ROW_TS)));
            r.setField(7, (long) rank);
            return r;
        }
    }
}
