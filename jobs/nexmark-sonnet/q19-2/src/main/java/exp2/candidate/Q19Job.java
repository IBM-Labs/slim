// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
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

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * Nexmark q19: per auction, the 10 best bids by price (Stage 3 summary: price DESC, dateTime, bidder, extra).
 * Heap table auction -> blob of the top-10 summary, snapshotted through OwnedState (Stage 4 layout).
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

        DataStream<RowData> bids = events
            .filter(e -> e.getInt(Plumbing.EVENT_TYPE) == Plumbing.BID).name("bids")
            .map(e -> e.getRow(Plumbing.BID_ROW, 7), InternalTypeInfo.of(Plumbing.BID_TYPE)).name("bid-row");

        DataStream<RowData> rows = bids
            .keyBy(r -> r.getLong(Plumbing.B_AUCTION))
            .transform("top10", InternalTypeInfo.of(OUT), new Top10Op());

        Plumbing.sink(rows, OUT, new String[] {"auction", "rank_number"}, a);
        env.execute(a.get("job-name"));
    }

    static final class Top10Op extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<RowData, RowData>, BoundedOneInput {

        static long getL(byte[] b, int o) {
            long v = 0;
            for (int i = 0; i < 8; i++) {
                v = (v << 8) | (b[o + i] & 0xFF);
            }
            return v;
        }

        static void setL(byte[] b, int o, long v) {
            for (int i = 7; i >= 0; i--) {
                b[o + i] = (byte) v;
                v >>>= 8;
            }
        }

        static int getI(byte[] b, int o) {
            return ((b[o] & 0xFF) << 24) | ((b[o + 1] & 0xFF) << 16) | ((b[o + 2] & 0xFF) << 8) | (b[o + 3] & 0xFF);
        }

        static void setI(byte[] b, int o, int v) {
            b[o] = (byte) (v >>> 24);
            b[o + 1] = (byte) (v >>> 16);
            b[o + 2] = (byte) (v >>> 8);
            b[o + 3] = (byte) v;
        }

        static short getS(byte[] b, int o) {
            return (short) (((b[o] & 0xFF) << 8) | (b[o + 1] & 0xFF));
        }

        static void setS(byte[] b, int o, short v) {
            b[o] = (byte) (v >>> 8);
            b[o + 1] = (byte) v;
        }
        static final long EMPTY = Long.MIN_VALUE;
        static final long NUM_MASK = (1L << 40) - 1;
        static final int HDR = 13;         // count(1), price of the last entry (8), used length (4)
        static final int FIX = 2 + 8 + 8 + 8 + 4 + 4; // len, price, bidder, dateTime, channel no, url no
        static final int FLUSH_AT = 8192;

        private transient long[] keys;
        private transient byte[][] vals;
        private transient int size, mask;
        private transient long[] dirty;
        private transient int ndirty;
        private transient OwnedState st;
        private transient byte[] scratch;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            keys = new long[1 << 12];
            Arrays.fill(keys, EMPTY);
            vals = new byte[1 << 12][];
            mask = keys.length - 1;
            size = 0;
            dirty = new long[1024];
            scratch = new byte[256];
            st = OwnedState.create(this, "top10", new OwnedState.Codec() {
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    int s = find(id);
                    if (s < 0) {
                        return false;
                    }
                    byte[] b = vals[s];
                    int n = blobLen(b);
                    out.writeInt(n);
                    out.write(b, 0, n);
                    return true;
                }

                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    int n = in.readInt();
                    byte[] b = new byte[n];
                    in.readFully(b);
                    put(id, b);
                }
            });
        }

        private static int blobLen(byte[] b) {
            return getI(b, 9);
        }

        private static int hash(long k) {
            long h = k * 0x9E3779B97F4A7C15L;
            return (int) (h >>> 32);
        }

        /** Slot of id, or -1. */
        private int find(long id) {
            int s = hash(id) & mask;
            while (true) {
                long k = keys[s];
                if (k == id) {
                    return s;
                }
                if (k == EMPTY) {
                    return -1;
                }
                s = (s + 1) & mask;
            }
        }

        private void put(long id, byte[] b) {
            int s = hash(id) & mask;
            while (true) {
                long k = keys[s];
                if (k == id) {
                    vals[s] = b;
                    return;
                }
                if (k == EMPTY) {
                    keys[s] = id;
                    vals[s] = b;
                    if (++size * 2 > keys.length) {
                        grow();
                    }
                    return;
                }
                s = (s + 1) & mask;
            }
        }

        private void grow() {
            long[] ok = keys;
            byte[][] ov = vals;
            keys = new long[ok.length * 2];
            Arrays.fill(keys, EMPTY);
            vals = new byte[ok.length * 2][];
            mask = keys.length - 1;
            for (int i = 0; i < ok.length; i++) {
                if (ok[i] != EMPTY) {
                    int s = hash(ok[i]) & mask;
                    while (keys[s] != EMPTY) {
                        s = (s + 1) & mask;
                    }
                    keys[s] = ok[i];
                    vals[s] = ov[i];
                }
            }
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) throws Exception {
            RowData b = rec.getValue();
            long auction = b.getLong(Plumbing.B_AUCTION);
            long price = b.isNullAt(Plumbing.B_PRICE) ? EMPTY : b.getLong(Plumbing.B_PRICE);
            int slot = find(auction);
            byte[] old = slot < 0 ? null : vals[slot];
            int cnt = old == null ? 0 : old[0];
            if (cnt == 10 && price < (long) getL(old, 1)) {
                return;
            }
            long bidder = b.getLong(Plumbing.B_BIDDER);
            long dt = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            byte[] extra = b.getString(Plumbing.B_EXTRA).toBytes();
            int elen = FIX + extra.length;
            // find the insert position: first existing entry the new one precedes
            int o = HDR;
            int pos = cnt;
            int posOff = -1;
            for (int i = 0; i < cnt; i++) {
                int len = (short) getS(old, o) & 0xFFFF;
                if (precedes(price, dt, bidder, extra, old, o, len)) {
                    pos = i;
                    posOff = o;
                    break;
                }
                o += len;
            }
            if (posOff < 0) {
                posOff = o; // end of the entries
            }
            if (pos >= 10) {
                return;
            }
            int kgNow = st.keyGroupOf(auction);
            long chCode = codeOf(b.getString(Plumbing.B_CHANNEL), 0, kgNow);
            long urlCode = codeOf(b.getString(Plumbing.B_URL), 1, kgNow);
            int total = old == null ? HDR : blobLen(old);
            int dropLen = 0;
            if (cnt == 10) {
                int lo = HDR;
                for (int i = 0; i < 9; i++) {
                    lo += (short) getS(old, lo) & 0xFFFF;
                }
                dropLen = (short) getS(old, lo) & 0xFFFF;
            }
            int tail = total - dropLen - posOff;
            int newTotal = posOff + elen + tail;
            byte[] nb;
            if (old != null && newTotal <= old.length) {
                nb = old;
                System.arraycopy(old, posOff, nb, posOff + elen, tail);
            } else {
                nb = new byte[cnt + 1 >= 10 ? newTotal : newTotal + elen];
                if (old != null) {
                    System.arraycopy(old, 0, nb, 0, posOff);
                    System.arraycopy(old, posOff, nb, posOff + elen, tail);
                }
            }
            int w = posOff;
            setS(nb, w, (short) elen);
            setL(nb, w + 2, price);
            setL(nb, w + 10, bidder);
            setL(nb, w + 18, dt);
            setI(nb, w + 26, (int) (chCode & NUM_MASK));
            setI(nb, w + 30, (int) (urlCode & NUM_MASK));
            System.arraycopy(extra, 0, nb, w + FIX, extra.length);
            int nc = Math.min(cnt + 1, 10);
            nb[0] = (byte) nc;
            setI(nb, 9, newTotal);
            int lo = HDR;
            for (int i = 0; i < nc - 1; i++) {
                lo += (short) getS(nb, lo) & 0xFFFF;
            }
            setL(nb, 1, (long) getL(nb, lo + 2));
            if (slot < 0) {
                put(auction, nb);
            } else {
                vals[slot] = nb;
            }
            st.changed(auction >> 10, auction);
            if (ndirty == dirty.length) {
                dirty = Arrays.copyOf(dirty, ndirty * 2);
            }
            dirty[ndirty++] = auction;
            if (ndirty >= FLUSH_AT) {
                flush();
            }
        }

        /** Does the new bid come strictly before the entry at offset o (price DESC, dateTime, bidder, extra)? */
        private static boolean precedes(long price, long dt, long bidder, byte[] extra, byte[] b, int o, int len) {
            long p = (long) getL(b, o + 2);
            if (price != p) {
                return price > p;
            }
            long d = (long) getL(b, o + 18);
            if (dt != d) {
                return dt < d;
            }
            long bd = (long) getL(b, o + 10);
            if (bidder != bd) {
                return bidder < bd;
            }
            return Arrays.compareUnsigned(extra, 0, extra.length, b, o + FIX, o + len) < 0;
        }

        private static final int CSZ = 1 << 21;
        private final StringData[][] cacheS = new StringData[2][CSZ];
        private final long[][] cacheC = new long[2][CSZ];
        private final int[][] cacheK = new int[2][CSZ];

        private long codeOf(StringData sdv, int which, int kg) {
            int h = sdv.hashCode() * 0x9E3779B1 + kg * 0x85EBCA6B;
            int i = (h ^ (h >>> 15)) & (CSZ - 1);
            StringData c = cacheS[which][i];
            if (c != null && cacheK[which][i] == kg && c.equals(sdv)) {
                return cacheC[which][i];
            }
            long code = st.code(sdv.toString());
            cacheS[which][i] = StringData.fromBytes(sdv.toBytes());
            cacheC[which][i] = code;
            cacheK[which][i] = kg;
            return code;
        }

        private StringData[][] strs = new StringData[0][];

        private StringData strOf(int kg, int num) {
            if (kg >= strs.length) {
                strs = Arrays.copyOf(strs, Math.max(kg + 1, strs.length * 2));
            }
            StringData[] a = strs[kg];
            if (a == null || num >= a.length) {
                a = a == null ? new StringData[Math.max(64, num + 1)] : Arrays.copyOf(a, Math.max(num + 1, a.length * 2));
                strs[kg] = a;
            }
            StringData s = a[num];
            if (s == null) {
                s = StringData.fromString(st.string(((long) kg << 40) | num));
                a[num] = s;
            }
            return s;
        }

        private void flush() {
            if (ndirty == 0) {
                return;
            }
            Arrays.sort(dirty, 0, ndirty);
            long prev = EMPTY;
            StreamRecord<RowData> rec = new StreamRecord<>(null);
            for (int d = 0; d < ndirty; d++) {
                long auction = dirty[d];
                if (auction == prev) {
                    continue;
                }
                prev = auction;
                int s = find(auction);
                byte[] b = vals[s];
                int kg = st.keyGroupOf(auction);
                int o = HDR;
                for (int i = 1; i <= b[0]; i++) {
                    int len = (short) getS(b, o) & 0xFFFF;
                    GenericRowData r = new GenericRowData(8);
                    r.setField(0, auction);
                    r.setField(1, (long) getL(b, o + 10));
                    long p = (long) getL(b, o + 2);
                    r.setField(2, p == EMPTY ? null : (Object) p);
                    r.setField(3, strOf(kg, (int) getI(b, o + 26)));
                    r.setField(4, strOf(kg, (int) getI(b, o + 30)));
                    r.setField(5, TimestampData.fromEpochMillis((long) getL(b, o + 18)));
                    r.setField(6, StringData.fromBytes(b, o + FIX, len - FIX));
                    r.setField(7, (long) i);
                    output.collect(rec.replace(r));
                    o += len;
                }
            }
            ndirty = 0;
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            flush();
        }

        @Override
        public void snapshotState(org.apache.flink.runtime.state.StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void endInput() throws Exception {
            flush();
        }
    }
}
