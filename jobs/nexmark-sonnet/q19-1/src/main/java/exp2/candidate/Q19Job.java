// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.runtime.state.StateInitializationContext;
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
 * Nexmark q19: top-10 bids per auction by price DESC (ties in arrival order), upsert keyed by (auction, rank_number).
 * Stage-3 summary: per auction the price-sorted top-10; Stage-4 layout: open-addressing id table per key group,
 * 10 slots per auction in primitive price array + one packed blob per bid, snapshotted through OwnedState.
 * Rank rows are emitted coalesced at checkpoint barriers and at end of input.
 */
public final class Q19Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra", "rank_number"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar(), new BigIntType()});

    static String[] key() { return new String[] {"auction", "rank_number"}; }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> bids = events
            .flatMap((FlatMapFunction<RowData, RowData>) (e, out) -> {
                if (e.getInt(Plumbing.EVENT_TYPE) == Plumbing.BID) {
                    out.collect(e.getRow(Plumbing.BID_ROW, 7));
                }
            })
            .returns(InternalTypeInfo.of(Plumbing.BID_TYPE))
            .name("bids");

        DataStream<RowData> rows = bids
            .keyBy(r -> r.getLong(Plumbing.B_AUCTION))
            .transform("top10", InternalTypeInfo.of(OUT), new Top10Operator())
            .name("top10");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    static final int K = 10;

    /** Top-10 of one auction, cached on the heap between checkpoint barriers. */
    static final class Entry {
        int cnt;
        final long[] price = new long[K];
        final byte[][] blob = new byte[K][];
        boolean dirty;
        long auction;
        int touch;
    }

    /** Open-addressing auction -> Entry cache; emptied at every barrier. */
    static final class Cache {
        long[] keys = new long[1 << 12];
        Entry[] vals = new Entry[1 << 12];
        int size;
        int mask = (1 << 12) - 1;

        static int hash(long k) {
            return (int) ((k * 0x9E3779B97F4A7C15L) >>> 32);
        }

        Entry get(long k) {
            int i = hash(k) & mask;
            while (true) {
                Entry e = vals[i];
                if (e == null) return null;
                if (keys[i] == k) return e;
                i = (i + 1) & mask;
            }
        }

        void put(long k, Entry e) {
            if ((size + 1) * 2 > keys.length) rehash();
            int i = hash(k) & mask;
            while (vals[i] != null) i = (i + 1) & mask;
            keys[i] = k;
            vals[i] = e;
            size++;
        }

        void rehash() {
            long[] ok = keys;
            Entry[] ov = vals;
            int n = ok.length * 2;
            keys = new long[n];
            vals = new Entry[n];
            mask = n - 1;
            for (int j = 0; j < ok.length; j++) {
                if (ov[j] != null) {
                    int i = hash(ok[j]) & mask;
                    while (vals[i] != null) i = (i + 1) & mask;
                    keys[i] = ok[j];
                    vals[i] = ov[j];
                }
            }
        }

        /** Drops the entries for which keep is false (already handled by the caller) by rebuilding the table. */
        void retain(int minTouch) {
            long[] ok = keys;
            Entry[] ov = vals;
            keys = new long[ok.length];
            vals = new Entry[ok.length];
            size = 0;
            for (int j = 0; j < ok.length; j++) {
                Entry e = ov[j];
                if (e != null && e.touch >= minTouch) {
                    int i = hash(ok[j]) & mask;
                    while (vals[i] != null) i = (i + 1) & mask;
                    keys[i] = ok[j];
                    vals[i] = e;
                    size++;
                }
            }
        }

        void clear() {
            if (keys.length > (1 << 20)) {
                keys = new long[1 << 12];
                vals = new Entry[1 << 12];
                mask = (1 << 12) - 1;
            } else {
                Arrays.fill(vals, null);
            }
            size = 0;
        }
    }

    static byte[] serialize(Entry e) {
        int len = 1;
        for (int j = 0; j < e.cnt; j++) len += 12 + e.blob[j].length;
        byte[] b = new byte[len];
        b[0] = (byte) e.cnt;
        int o = 1;
        for (int j = 0; j < e.cnt; j++) {
            putLong(b, o, e.price[j]);
            putLong4(b, o + 8, e.blob[j].length);
            o += 12;
            System.arraycopy(e.blob[j], 0, b, o, e.blob[j].length);
            o += e.blob[j].length;
        }
        return b;
    }

    static void deserialize(byte[] b, Entry e) {
        e.cnt = b[0];
        int o = 1;
        for (int j = 0; j < e.cnt; j++) {
            e.price[j] = getLong(b, o);
            int l = getInt(b, o + 8);
            o += 12;
            e.blob[j] = Arrays.copyOfRange(b, o, o + l);
            o += l;
        }
    }

    // ---- blob encoding: bidder(8) dateTime(8) channelTag.. urlTag.. extra(rest) ----
    static final int NHOT = 4;
    static String hot(int i) {
        switch (i) {
            case 0: return "Google";
            case 1: return "Facebook";
            case 2: return "Baidu";
            default: return "Apple";
        }
    }
    static final String URL_PRE = "https://www.nexmark.com/";
    static final String URL_SUF = "/item.htm?query=1";
    static final String CH_PRE = "channel-";

    static void putLong(byte[] b, int o, long v) {
        for (int i = 0; i < 8; i++) b[o + i] = (byte) (v >>> (56 - 8 * i));
    }

    static long getLong(byte[] b, int o) {
        long v = 0;
        for (int i = 0; i < 8; i++) v = (v << 8) | (b[o + i] & 0xFF);
        return v;
    }

    static int getInt(byte[] b, int o) {
        return ((b[o] & 0xFF) << 24) | ((b[o + 1] & 0xFF) << 16) | ((b[o + 2] & 0xFF) << 8) | (b[o + 3] & 0xFF);
    }

    static byte[] encode(RowData bid) {
        long bidder = bid.getLong(Plumbing.B_BIDDER);
        long dt = bid.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        String ch = bid.getString(Plumbing.B_CHANNEL).toString();
        String url = bid.getString(Plumbing.B_URL).toString();
        byte[] ex = bid.getString(Plumbing.B_EXTRA).toBytes();
        // channel
        int chTag = 0;
        int chNum = 0;
        byte[] chRaw = null;
        for (int i = 0; i < NHOT; i++) if (hot(i).equals(ch)) chTag = i + 1;
        if (chTag == 0 && ch.startsWith(CH_PRE) && ch.length() < CH_PRE.length() + 10) {
            try {
                chNum = Integer.parseInt(ch.substring(CH_PRE.length()));
                if (chNum >= 0 && Integer.toString(chNum).equals(ch.substring(CH_PRE.length()))) chTag = 5;
            } catch (NumberFormatException e) {
                chTag = 0;
            }
        }
        if (chTag == 0) chRaw = ch.getBytes(StandardCharsets.UTF_8);
        // url
        byte[] urlB;
        int uTag;
        if (url.startsWith(URL_PRE) && url.endsWith(URL_SUF) && url.length() >= URL_PRE.length() + URL_SUF.length()
            && url.length() - URL_PRE.length() - URL_SUF.length() < 255 && isAscii(url)) {
            urlB = url.substring(URL_PRE.length(), url.length() - URL_SUF.length()).getBytes(StandardCharsets.US_ASCII);
            uTag = 1;
        } else {
            urlB = url.getBytes(StandardCharsets.UTF_8);
            uTag = 0;
        }
        int len = 16 + 1 + (chTag == 5 ? 4 : chTag == 0 ? 4 + chRaw.length : 0) + 1 + 4 + urlB.length + ex.length;
        byte[] b = new byte[len];
        putLong(b, 0, bidder);
        putLong(b, 8, dt);
        int o = 16;
        b[o++] = (byte) chTag;
        if (chTag == 5) {
            putLong4(b, o, chNum);
            o += 4;
        } else if (chTag == 0) {
            putLong4(b, o, chRaw.length);
            o += 4;
            System.arraycopy(chRaw, 0, b, o, chRaw.length);
            o += chRaw.length;
        }
        b[o++] = (byte) uTag;
        putLong4(b, o, urlB.length);
        o += 4;
        System.arraycopy(urlB, 0, b, o, urlB.length);
        o += urlB.length;
        System.arraycopy(ex, 0, b, o, ex.length);
        return b;
    }

    static void putLong4(byte[] b, int o, int v) {
        b[o] = (byte) (v >>> 24);
        b[o + 1] = (byte) (v >>> 16);
        b[o + 2] = (byte) (v >>> 8);
        b[o + 3] = (byte) v;
    }

    static boolean isAscii(String s) {
        for (int i = 0; i < s.length(); i++) if (s.charAt(i) > 127) return false;
        return true;
    }

    static GenericRowData decode(long auction, long price, byte[] b, long rank) {
        long bidder = getLong(b, 0);
        long dt = getLong(b, 8);
        int o = 16;
        int chTag = b[o++];
        String ch;
        if (chTag >= 1 && chTag <= 4) {
            ch = hot(chTag - 1);
        } else if (chTag == 5) {
            ch = CH_PRE + getInt(b, o);
            o += 4;
        } else {
            int l = getInt(b, o);
            o += 4;
            ch = new String(b, o, l, StandardCharsets.UTF_8);
            o += l;
        }
        int uTag = b[o++];
        int ul = getInt(b, o);
        o += 4;
        String url = uTag == 1
            ? URL_PRE + new String(b, o, ul, StandardCharsets.US_ASCII) + URL_SUF
            : new String(b, o, ul, StandardCharsets.UTF_8);
        o += ul;
        GenericRowData r = new GenericRowData(8);
        r.setField(0, auction);
        r.setField(1, bidder);
        r.setField(2, price);
        r.setField(3, StringData.fromString(ch));
        r.setField(4, StringData.fromString(url));
        r.setField(5, TimestampData.fromEpochMillis(dt));
        r.setField(6, StringData.fromBytes(b, o, b.length - o));
        r.setField(7, rank);
        return r;
    }

    static final int ROTATE = 400_000;

    static final class Top10Operator extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<RowData, RowData>, BoundedOneInput {
        private transient Cache cache;
        private transient Entry[] dirtyList;
        private transient int nDirty;
        private transient org.apache.flink.api.common.state.ValueState<byte[]> state;
        private transient OwnedState st;
        private transient long lastKey;
        private transient Entry lastEntry;
        private transient int epoch;
        private transient int sinceRotate;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            outRec = new StreamRecord<>(null);
            cache = new Cache();
            dirtyList = new Entry[1024];
            nDirty = 0;
            lastEntry = null;
            epoch = 0;
            state = getPartitionedState(new org.apache.flink.api.common.state.ValueStateDescriptor<byte[]>(
                "cold", org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
            st = OwnedState.create(this, "hot", new OwnedState.Codec() {
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    Entry e = cache.get(id);
                    if (e == null) return false;
                    out.writeByte(e.cnt);
                    for (int j = 0; j < e.cnt; j++) {
                        out.writeLong(e.price[j]);
                        out.writeInt(e.blob[j].length);
                        out.write(e.blob[j]);
                    }
                    return true;
                }

                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    Entry e = new Entry();
                    e.auction = id;
                    e.cnt = in.readUnsignedByte();
                    for (int j = 0; j < e.cnt; j++) {
                        e.price[j] = in.readLong();
                        byte[] b = new byte[in.readInt()];
                        in.readFully(b);
                        e.blob[j] = b;
                    }
                    cache.put(id, e);
                }
            });
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) throws Exception {
            RowData bid = rec.getValue();
            long price = bid.getLong(Plumbing.B_PRICE);
            long auction = bid.getLong(Plumbing.B_AUCTION);
            if (++sinceRotate >= ROTATE) rotate();
            Entry e;
            if (lastEntry != null && lastKey == auction) {
                e = lastEntry;
            } else {
                e = cache.get(auction);
                if (e == null) {
                    e = new Entry();
                    e.auction = auction;
                    byte[] cur = state.value();
                    if (cur != null) deserialize(cur, e);
                    cache.put(auction, e);
                }
                lastKey = auction;
                lastEntry = e;
            }
            e.touch = epoch;
            int c = e.cnt;
            long[] pr = e.price;
            int pos = c;
            while (pos > 0 && pr[pos - 1] < price) pos--;
            if (pos >= K) return;
            byte[] b = encode(bid);
            int last = c < K ? c : K - 1;
            for (int j = last; j > pos; j--) {
                pr[j] = pr[j - 1];
                e.blob[j] = e.blob[j - 1];
            }
            pr[pos] = price;
            e.blob[pos] = b;
            if (c < K) e.cnt = c + 1;
            st.changed(0, auction);
            if (!e.dirty) {
                e.dirty = true;
                if (nDirty == dirtyList.length) dirtyList = Arrays.copyOf(dirtyList, nDirty * 2);
                dirtyList[nDirty++] = e;
            }
        }

        private transient StreamRecord<RowData> outRec;

        private void emit(Entry e) {
            for (int j = 0; j < e.cnt; j++) {
                output.collect(outRec.replace(decode(e.auction, e.price[j], e.blob[j], j + 1)));
            }
        }

        /** Moves the entries untouched for a whole epoch to managed keyed state (cold tier). */
        private void rotate() throws Exception {
            sinceRotate = 0;
            epoch++;
            int minTouch = epoch - 1;
            Object key = getCurrentKey();
            Cache c = cache;
            for (int j = 0; j < c.vals.length; j++) {
                Entry e = c.vals[j];
                if (e != null && e.touch < minTouch) {
                    if (e.dirty) {
                        emit(e);
                        e.dirty = false;
                    }
                    setCurrentKey(e.auction);
                    state.update(serialize(e));
                    st.changedIn(st.keyGroupOf(e.auction), 0, e.auction);
                }
            }
            // compact the dirty list (evicted entries are no longer dirty)
            int n = 0;
            for (int d = 0; d < nDirty; d++) {
                Entry e = dirtyList[d];
                if (e.dirty) dirtyList[n++] = e;
            }
            for (int d = n; d < nDirty; d++) dirtyList[d] = null;
            nDirty = n;
            c.retain(minTouch);
            lastEntry = null;
            setCurrentKey(key);
        }

        private void flush() {
            for (int d = 0; d < nDirty; d++) {
                Entry e = dirtyList[d];
                dirtyList[d] = null;
                e.dirty = false;
                emit(e);
            }
            nDirty = 0;
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            flush();
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void endInput() throws Exception {
            flush();
        }
    }
}
