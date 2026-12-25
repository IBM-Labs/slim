// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;

/**
 * Nexmark q19 (see q19.sql): per auction, the top 10 bids by price DESC (ties in arrival order), as an upsert stream
 * keyed by (auction, rank_number).
 *
 * <p>Stage 3 summary: an auction's current top-10 rows; Stage 4 layout: one packed {@code ValueState<byte[]>} per
 * auction. Before the shuffle, a stateless-in-effect filter chained to the source projects bids to a packed byte
 * record and drops a bid that this source subtask has already seen beaten by 10 earlier bids of the same auction
 * (those 10 reach the rank operator before it on the same channel, so it can never enter the top 10). The filter's
 * table is a cache: losing it on restore only forwards more bids.
 */
public final class Q19Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra", "rank_number"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar(), new BigIntType()});

    static final int TOP = 10;
    // record/row flags
    static final int F_PRICE_NULL = 1, F_BIDDER_NULL = 2, F_DT_NULL = 4, F_AUCTION_NULL = 8;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<byte[]> bids = events.flatMap(new BidFilter())
            .returns(PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO).name("bids");

        DataStream<RowData> rows = bids.keyBy(new AuctionKey(), Types.LONG)
            .transform("rank", InternalTypeInfo.of(OUT), new Rank());

        Plumbing.sink(rows, OUT, new String[] {"auction", "rank_number"}, a);
        env.execute(a.get("job-name"));
    }

    // ---------------------------------------------------------------- packed record
    // record = flags(1) auction(8) | row ; row = flags(1) price(8) bidder(8) dt(8) 4 x (varint len+1, 0 = null; bytes)

    static long getLong(byte[] b, int p) {
        return ((long) (b[p] & 0xff) << 56) | ((long) (b[p + 1] & 0xff) << 48) | ((long) (b[p + 2] & 0xff) << 40)
            | ((long) (b[p + 3] & 0xff) << 32) | ((long) (b[p + 4] & 0xff) << 24) | ((long) (b[p + 5] & 0xff) << 16)
            | ((long) (b[p + 6] & 0xff) << 8) | ((long) (b[p + 7] & 0xff));
    }

    static void putLong(byte[] b, int p, long v) {
        for (int i = 7; i >= 0; i--) {
            b[p + i] = (byte) v;
            v >>>= 8;
        }
    }

    static int varLen(int v) {
        int n = 1;
        while ((v & ~0x7f) != 0) {
            v >>>= 7;
            n++;
        }
        return n;
    }

    static int putVar(byte[] b, int p, int v) {
        while ((v & ~0x7f) != 0) {
            b[p++] = (byte) ((v & 0x7f) | 0x80);
            v >>>= 7;
        }
        b[p++] = (byte) v;
        return p;
    }

    /** Position after the row starting at p. */
    static int skipRow(byte[] b, int p) {
        p += 25;
        for (int s = 0; s < 4; s++) {
            int v = 0, shift = 0, x;
            do {
                x = b[p++];
                v |= (x & 0x7f) << shift;
                shift += 7;
            } while ((x & 0x80) != 0);
            if (v > 0) {
                p += v - 1;
            }
        }
        return p;
    }

    static final class AuctionKey implements KeySelector<byte[], Long> {
        @Override
        public Long getKey(byte[] r) {
            return (r[0] & F_AUCTION_NULL) != 0 ? Long.MIN_VALUE : getLong(r, 1);
        }
    }

    // ---------------------------------------------------------------- pre-filter, chained to the source

    static final class BidFilter extends RichFlatMapFunction<RowData, byte[]> {
        private static final int SLOTS = 1 << 19;
        private transient long[] ids;
        private transient byte[] cnt;
        private transient long[] prices; // SLOTS x TOP, descending
        private final byte[][] strs = new byte[4][];

        @Override
        public void open(OpenContext ctx) {
            ids = new long[SLOTS];
            cnt = new byte[SLOTS];
            prices = new long[SLOTS * TOP];
        }

        @Override
        public void flatMap(RowData e, Collector<byte[]> out) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            int flags = 0;
            long auction = 0, price = 0, bidder = 0, dt = 0;
            if (b.isNullAt(Plumbing.B_AUCTION)) {
                flags |= F_AUCTION_NULL;
            } else {
                auction = b.getLong(Plumbing.B_AUCTION);
            }
            if (b.isNullAt(Plumbing.B_PRICE)) {
                flags |= F_PRICE_NULL;
            } else {
                price = b.getLong(Plumbing.B_PRICE);
                if ((flags & F_AUCTION_NULL) == 0 && dominated(auction, price)) {
                    return;
                }
            }
            if (b.isNullAt(Plumbing.B_BIDDER)) {
                flags |= F_BIDDER_NULL;
            } else {
                bidder = b.getLong(Plumbing.B_BIDDER);
            }
            if (b.isNullAt(Plumbing.B_DATE_TIME)) {
                flags |= F_DT_NULL;
            } else {
                dt = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            }
            int len = 34;
            strs[0] = b.isNullAt(Plumbing.B_CHANNEL) ? null : b.getString(Plumbing.B_CHANNEL).toBytes();
            strs[1] = b.isNullAt(Plumbing.B_URL) ? null : b.getString(Plumbing.B_URL).toBytes();
            strs[2] = b.isNullAt(Plumbing.B_EXTRA) ? null : b.getString(Plumbing.B_EXTRA).toBytes();
            strs[3] = null;
            for (int s = 0; s < 4; s++) {
                len += strs[s] == null ? 1 : varLen(strs[s].length + 1) + strs[s].length;
            }
            byte[] r = new byte[len];
            r[0] = (byte) flags;
            putLong(r, 1, auction);
            r[9] = (byte) flags;
            putLong(r, 10, price);
            putLong(r, 18, bidder);
            putLong(r, 26, dt);
            int p = 34;
            for (int s = 0; s < 4; s++) {
                if (strs[s] == null) {
                    r[p++] = 0;
                } else {
                    p = putVar(r, p, strs[s].length + 1);
                    System.arraycopy(strs[s], 0, r, p, strs[s].length);
                    p += strs[s].length;
                }
            }
            out.collect(r);
        }

        /** True if 10 bids of this auction already forwarded by this subtask beat (or tie) the price. */
        private boolean dominated(long auction, long price) {
            int h = (int) ((auction * 0x9E3779B97F4A7C15L) >>> 45);
            int base = h * TOP;
            if (ids[h] != auction || cnt[h] == 0) {
                ids[h] = auction;
                cnt[h] = 1;
                prices[base] = price;
                return false;
            }
            int n = cnt[h];
            if (n == TOP && price <= prices[base + TOP - 1]) {
                return true;
            }
            int i = n == TOP ? TOP - 1 : n;
            while (i > 0 && prices[base + i - 1] < price) {
                prices[base + i] = prices[base + i - 1];
                i--;
            }
            prices[base + i] = price;
            if (n < TOP) {
                cnt[h] = (byte) (n + 1);
            }
            return false;
        }
    }

    // ---------------------------------------------------------------- rank
    // Heap state (Stage-4 classes on the heap, checkpointed through OwnedState): an open-addressing table
    // auction -> packed top 10 = n(1) row_0 .. row_{n-1} in rank order;
    // row = flags(1) price(8) bidder(8) dt(8) channel(4) url(4) extra(varint len+1, 0 = null; bytes).
    // channel/url are OwnedState dictionary codes of the auction's key group (index within it; -1 = null).

    static final int ROW_FIXED = 33;

    static int skipHeapRow(byte[] b, int p) {
        p += ROW_FIXED;
        int v = 0, shift = 0, x;
        do {
            x = b[p++];
            v |= (x & 0x7f) << shift;
            shift += 7;
        } while ((x & 0x80) != 0);
        return v > 0 ? p + v - 1 : p;
    }

    static void putInt(byte[] b, int p, int v) {
        b[p] = (byte) (v >>> 24);
        b[p + 1] = (byte) (v >>> 16);
        b[p + 2] = (byte) (v >>> 8);
        b[p + 3] = (byte) v;
    }

    static int getInt(byte[] b, int p) {
        return ((b[p] & 0xff) << 24) | ((b[p + 1] & 0xff) << 16) | ((b[p + 2] & 0xff) << 8) | (b[p + 3] & 0xff);
    }

    static final class Rank extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<byte[], RowData> {
        private static final long CODE_MASK = (1L << 40) - 1;
        private final int[] starts = new int[TOP + 1];
        // open-addressing table auction -> packed top 10 (vals[i] == null: empty slot)
        private transient long[] keys;
        private transient byte[][] vals;
        private transient int size, mask;
        private transient OwnedState st;
        private transient long[] scKeys;
        private transient StringData[] scVals;
        private transient int scSize;
        private transient Output<StreamRecord<RowData>> sink;
        private transient StreamRecord<RowData> outRec;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            keys = new long[1 << 16];
            vals = new byte[1 << 16][];
            mask = (1 << 16) - 1;
            size = 0;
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
        public void open() throws Exception {
            super.open();
            scKeys = new long[1 << 15];
            scVals = new StringData[1 << 15];
            sink = output;
            outRec = new StreamRecord<>(null);
        }

        private static int slot(long key, int mask) {
            return (int) ((key * 0x9E3779B97F4A7C15L) >>> 40) & mask;
        }

        byte[] get(long key) {
            int i = slot(key, mask);
            byte[] v;
            while ((v = vals[i]) != null) {
                if (keys[i] == key) {
                    return v;
                }
                i = (i + 1) & mask;
            }
            return null;
        }

        void put(long key, byte[] val) {
            int i = slot(key, mask);
            while (vals[i] != null) {
                if (keys[i] == key) {
                    vals[i] = val;
                    return;
                }
                i = (i + 1) & mask;
            }
            keys[i] = key;
            vals[i] = val;
            if (++size * 3 > mask * 2) {
                grow();
            }
        }

        private void grow() {
            long[] ok = keys;
            byte[][] ov = vals;
            int cap = ok.length * 2;
            keys = new long[cap];
            vals = new byte[cap][];
            mask = cap - 1;
            for (int j = 0; j < ok.length; j++) {
                if (ov[j] != null) {
                    int i = slot(ok[j], mask);
                    while (vals[i] != null) {
                        i = (i + 1) & mask;
                    }
                    keys[i] = ok[j];
                    vals[i] = ov[j];
                }
            }
        }

        private int codeOf(byte[] r, int p, int len) {
            if (len == 0) {
                return -1;
            }
            String str = new String(r, p, len - 1, StandardCharsets.UTF_8);
            return (int) (st.code(str) & CODE_MASK);
        }

        private StringData str(int kg, int n) {
            if (n < 0) {
                return null;
            }
            long c = ((long) kg << 40) | n;
            int m = scKeys.length - 1;
            int i = (int) ((c * 0x9E3779B97F4A7C15L) >>> 40) & m;
            StringData d;
            while ((d = scVals[i]) != null) {
                if (scKeys[i] == c) {
                    return d;
                }
                i = (i + 1) & m;
            }
            d = StringData.fromString(st.string(c));
            scKeys[i] = c;
            scVals[i] = d;
            if (++scSize * 2 > m) {
                long[] ok = scKeys;
                StringData[] ov = scVals;
                scKeys = new long[ok.length * 2];
                scVals = new StringData[ok.length * 2];
                m = scKeys.length - 1;
                for (int j = 0; j < ok.length; j++) {
                    if (ov[j] != null) {
                        int t = (int) ((ok[j] * 0x9E3779B97F4A7C15L) >>> 40) & m;
                        while (scVals[t] != null) {
                            t = (t + 1) & m;
                        }
                        scKeys[t] = ok[j];
                        scVals[t] = ov[j];
                    }
                }
            }
            return d;
        }

        @Override
        public void processElement(StreamRecord<byte[]> rec) throws Exception {
            byte[] r = rec.getValue();
            if (rec.hasTimestamp()) {
                outRec.setTimestamp(rec.getTimestamp());
            } else {
                outRec.eraseTimestamp();
            }
            boolean newNull = (r[9] & F_PRICE_NULL) != 0;
            long newPrice = getLong(r, 10);
            boolean auctionNull = (r[0] & F_AUCTION_NULL) != 0;
            long key = auctionNull ? Long.MIN_VALUE : getLong(r, 1);
            byte[] s = get(key);
            int n = s == null ? 0 : s[0];
            int p = 1;
            int k = n;
            for (int i = 0; i < n; i++) {
                starts[i] = p;
                if (k == n && !newNull) {
                    boolean rowNull = (s[p] & F_PRICE_NULL) != 0;
                    if (rowNull || getLong(s, p + 1) < newPrice) {
                        k = i;
                    }
                }
                p = skipHeapRow(s, p);
            }
            starts[n] = p;
            if (k >= TOP) {
                return;
            }
            // re-encode the record's row: channel/url as dictionary codes, extra inline
            int q = 34;
            int[] lens = new int[3];
            int[] offs = new int[3];
            for (int f = 0; f < 3; f++) {
                int v = 0, shift = 0, x;
                do {
                    x = r[q++];
                    v |= (x & 0x7f) << shift;
                    shift += 7;
                } while ((x & 0x80) != 0);
                lens[f] = v;
                offs[f] = q;
                if (v > 0) {
                    q += v - 1;
                }
            }
            int ch = codeOf(r, offs[0], lens[0]);
            int url = codeOf(r, offs[1], lens[1]);
            int xl = lens[2];
            int rowLen = ROW_FIXED + varLen(xl) + (xl > 0 ? xl - 1 : 0);
            int keep = Math.min(n, TOP - 1); // rows of the old state that remain
            int newN = keep + 1;
            int tailEnd = starts[keep];
            byte[] ns = new byte[1 + (tailEnd - 1) + rowLen];
            ns[0] = (byte) newN;
            int headLen = starts[k] - 1;
            if (headLen > 0) {
                System.arraycopy(s, 1, ns, 1, headLen);
            }
            int w = 1 + headLen;
            System.arraycopy(r, 9, ns, w, 25);
            putInt(ns, w + 25, ch);
            putInt(ns, w + 29, url);
            int e = putVar(ns, w + ROW_FIXED, xl);
            if (xl > 1) {
                System.arraycopy(r, offs[2], ns, e, xl - 1);
            }
            if (tailEnd > starts[k]) {
                System.arraycopy(s, starts[k], ns, w + rowLen, tailEnd - starts[k]);
            }
            put(key, ns);
            st.changed(0, key);
            Long auction = auctionNull ? null : key;
            int kg = st.currentKeyGroup();
            for (int i = k; i < newN; i++) {
                w = emit(ns, w, auction, i + 1, kg);
            }
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        private int emit(byte[] b, int p, Long auction, long rank, int kg) {
            int flags = b[p];
            GenericRowData row = new GenericRowData(8);
            row.setField(0, auction);
            row.setField(1, (flags & F_BIDDER_NULL) != 0 ? null : getLong(b, p + 9));
            row.setField(2, (flags & F_PRICE_NULL) != 0 ? null : getLong(b, p + 1));
            row.setField(5, (flags & F_DT_NULL) != 0 ? null : TimestampData.fromEpochMillis(getLong(b, p + 17)));
            row.setField(7, rank);
            row.setField(3, str(kg, getInt(b, p + 25)));
            row.setField(4, str(kg, getInt(b, p + 29)));
            p += ROW_FIXED;
            int v = 0, shift = 0, x;
            do {
                x = b[p++];
                v |= (x & 0x7f) << shift;
                shift += 7;
            } while ((x & 0x80) != 0);
            StringData str = null;
            if (v > 0) {
                str = StringData.fromBytes(Arrays.copyOfRange(b, p, p + v - 1));
                p += v - 1;
            }
            row.setField(6, str);
            sink.collect(outRec.replace(row));
            return p;
        }
    }
}
