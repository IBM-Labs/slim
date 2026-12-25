// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * Nexmark q16 (channel statistics per day), see q16.sql, as designed in stages 1-4.
 *
 * <ol>
 *   <li>{@link Project}, chained to the source: keeps bids only, projected to the fields of the Stage-3 summary
 *       (key "channel|day", minute of day, price rank, bidder, auction).
 *   <li>{@link PerDay}, keyed by (channel, day): the Stage-3 summary on the heap (max minute, 4 bid counters,
 *       8 distinct counters, per kind an open-addressing id -> 4-bit mask table), checkpointed through
 *       {@link OwnedState} in pages of 8 ids. Upsert rows are emitted for changed keys before every checkpoint
 *       barrier and at end of input. A key is retired once the watermark passes the end of its day; the guard of
 *       {@code bd} (bounded_disorder) stops the job on a record of a retired day.
 * </ol>
 */
public final class Q16Job {
    static final RowType OUT;
    static final long DAY_MS = 86_400_000L;
    /** Stands for a null channel in the key string. */
    static final String NULL_CHANNEL = "\u0000";

    static {
        String[] counts = {"total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "total_bidders",
            "rank1_bidders", "rank2_bidders", "rank3_bidders", "total_auctions", "rank1_auctions", "rank2_auctions",
            "rank3_auctions"};
        String[] names = new String[15];
        LogicalType[] types = new LogicalType[15];
        names[0] = "channel"; names[1] = "day"; names[2] = "minute";
        types[0] = Plumbing.varchar(); types[1] = Plumbing.varchar(); types[2] = Plumbing.varchar();
        for (int i = 0; i < 12; i++) {
            names[3 + i] = counts[i];
            types[3 + i] = new BigIntType();
        }
        OUT = Plumbing.row(names, types);
    }

    /**
     * A projected bid. {@code key} routes the record: {@link #encodeKey} of (channel, day) when the channel has a
     * numeric code, otherwise a negative hash and the key string in {@code skey}. info = minute << 8 | kind << 4 |
     * mask, mask = price rank (0 = null price); kind bit 0 = bidder {@code id} present, bit 1 = auction {@code n0}.
     */
    public static final class B {
        public long key;
        public String skey;
        public int day;
        public int info;
        public long id;
        public long n0;
        /** Count messages (info bit 6): bids of ranks 2 and 3 (id = all bids, n0 = rank 1). */
        public long c2;
        public long c3;
        public B() {}
    }

    /** Pure code of a channel: 13, 9, 10, 2 the named channels (spread over subtasks), 5 null, N + 16 for "channel-N" (canonical N); -1 otherwise. */
    static long channelCode(String ch) {
        if (ch == null) {
            return 5;
        }
        int n = ch.length();
        if (n > 8 && n <= 19 && ch.startsWith("channel-")) {
            char c0 = ch.charAt(8);
            if (c0 == '0' && n != 9) {
                return -1;
            }
            long v = 0;
            for (int i = 8; i < n; i++) {
                char c = ch.charAt(i);
                if (c < '0' || c > '9') {
                    return -1;
                }
                v = v * 10 + (c - '0');
            }
            return v < (1L << 31) - 16 ? v + 16 : -1;
        }
        switch (ch) {
            case "Google": return 13;
            case "Facebook": return 9;
            case "Baidu": return 10;
            case "Apple": return 2;
            default: return -1;
        }
    }

    static String channelName(long code) {
        if (code >= 16) {
            return "channel-" + (code - 16);
        }
        switch ((int) code) {
            case 13: return "Google";
            case 9: return "Facebook";
            case 10: return "Baidu";
            case 2: return "Apple";
            default: return null;
        }
    }

    /** The numeric key of (channel, day), or -1 when it has none. */
    static long encodeKey(String ch, int day) {
        long c = channelCode(ch);
        if (c < 0 || day < 0 || day >= (1 << 24)) {
            return -1;
        }
        // high word the day, low word day ^ code: Long.hashCode is then the code alone, so a channel's subtask does
        // not depend on the day, and the four named codes are picked to land on four different subtasks
        return ((long) day << 32) | ((day ^ c) & 0xFFFFFFFFL);
    }

    static long keyCode(long key) {
        return ((int) key ^ (int) (key >>> 32)) & 0xFFFFFFFFL;
    }

    static String keyString(String ch, String dayStr) {
        return (ch == null ? NULL_CHANNEL : ch) + "|" + dayStr;
    }

    /** Compact network serializer of {@link B}. */
    public static final class BSer extends org.apache.flink.api.common.typeutils.base.TypeSerializerSingleton<B> {
        @Override public boolean isImmutableType() { return false; }
        @Override public B createInstance() { return new B(); }
        @Override public B copy(B f) {
            B b = new B();
            return copy(f, b);
        }
        @Override public B copy(B f, B b) {
            b.key = f.key; b.skey = f.skey; b.day = f.day; b.info = f.info; b.id = f.id; b.n0 = f.n0;
            b.c2 = f.c2; b.c3 = f.c3;
            return b;
        }
        @Override public int getLength() { return -1; }
        @Override public void serialize(B b, DataOutputView o) throws IOException {
            o.writeLong(b.key);
            o.writeInt(b.info);
            o.writeLong(b.id);
            o.writeLong(b.n0);
            if ((b.info & 64) != 0) {
                o.writeLong(b.c2);
                o.writeLong(b.c3);
            }
            if (b.key < 0) {
                o.writeInt(b.day);
                o.writeUTF(b.skey);
            }
        }
        @Override public B deserialize(DataInputView i) throws IOException {
            return deserialize(new B(), i);
        }
        @Override public B deserialize(B b, DataInputView i) throws IOException {
            b.key = i.readLong();
            b.info = i.readInt();
            b.id = i.readLong();
            b.n0 = i.readLong();
            if ((b.info & 64) != 0) {
                b.c2 = i.readLong();
                b.c3 = i.readLong();
            }
            if (b.key < 0) {
                b.day = i.readInt();
                b.skey = i.readUTF();
            } else {
                b.day = (int) (b.key >>> 32);
                b.skey = null;
            }
            return b;
        }
        @Override public void copy(DataInputView i, DataOutputView o) throws IOException {
            serialize(deserialize(i), o);
        }
        @Override public org.apache.flink.api.common.typeutils.TypeSerializerSnapshot<B> snapshotConfiguration() {
            return new BSnap();
        }
    }

    public static final class BSnap extends org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot<B> {
        public BSnap() { super(BSer::new); }
    }

    public static final class BInfo extends TypeInformation<B> {
        @Override public boolean isBasicType() { return false; }
        @Override public boolean isTupleType() { return false; }
        @Override public int getArity() { return 1; }
        @Override public int getTotalFields() { return 1; }
        @Override public Class<B> getTypeClass() { return B.class; }
        @Override public boolean isKeyType() { return false; }
        @Override public org.apache.flink.api.common.typeutils.TypeSerializer<B> createSerializer(
            org.apache.flink.api.common.serialization.SerializerConfig c) { return new BSer(); }
        @Override public String toString() { return "B"; }
        @Override public boolean equals(Object o) { return o instanceof BInfo; }
        @Override public int hashCode() { return 31; }
        @Override public boolean canEqual(Object o) { return o instanceof BInfo; }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<B> bids = Plumbing.events(env, a)
            .transform("project", new BInfo(), new Project());

        DataStream<RowData> rows = bids
            .keyBy(b -> b.key, org.apache.flink.api.common.typeinfo.Types.LONG)
            .transform("per-day", InternalTypeInfo.of(OUT), new PerDay());

        Plumbing.sink(rows, OUT, new String[] {"channel", "day"}, a);
        env.execute(a.get("job-name"));
    }

    /** Chained to the source: keeps bids and projects them to the fields of the Stage-3 summary. */
    static final class Project extends AbstractStreamOperator<B>
        implements OneInputStreamOperator<RowData, B>, BoundedOneInput {
        private static final int CACHE = 1 << 16;
        private static final int PEND = 1 << 13;
        /** (key << 1 | kind, id) -> rank bits already sent downstream from this subtask (not state: a miss only resends). */
        private transient long[] cKey;
        private transient long[] cId;
        private transient byte[] cBits;
        /** Count-only bids not yet sent, per numeric key: all, rank 1, 2, 3, max minute. */
        private transient long[] pKey;
        private transient long[][] pc;
        private transient int[] pMin;
        private transient int[] pUsed;
        private transient int pN;
        private transient int lastDay;
        private transient String lastDayStr;
        private transient B out;
        private transient StreamRecord<B> outRec;

        @Override
        public void open() throws Exception {
            super.open();
            out = new B();
            outRec = new StreamRecord<>(out);
            cKey = new long[CACHE];
            cId = new long[CACHE];
            cBits = new byte[CACHE];
            pKey = new long[PEND * 2];
            pc = new long[4][PEND * 2];
            pMin = new int[PEND * 2];
            pUsed = new int[PEND];
            lastDay = Integer.MIN_VALUE;
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) {
            RowData e = rec.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData r = e.getRow(Plumbing.BID_ROW, 7);
            long ts = r.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            int day = (int) Math.floorDiv(ts, DAY_MS);
            if (day != lastDay || lastDayStr == null) {
                lastDay = day;
                lastDayStr = LocalDate.ofEpochDay(day).toString();
            }
            String ch = r.isNullAt(Plumbing.B_CHANNEL) ? null : r.getString(Plumbing.B_CHANNEL).toString();
            B b = out;
            long key = encodeKey(ch, day);
            if (key < 0) {
                b.skey = keyString(ch, lastDayStr);
                key = -1L - (b.skey.hashCode() & 0xFFFFFFFFL);
            } else {
                b.skey = null;
            }
            b.key = key;
            b.day = day;
            int mask = 0;
            if (!r.isNullAt(Plumbing.B_PRICE)) {
                long p = r.getLong(Plumbing.B_PRICE);
                mask = p < 10_000 ? 1 : p < 1_000_000 ? 2 : 3;
            }
            int kind = 0;
            if (!r.isNullAt(Plumbing.B_BIDDER)) {
                kind |= 1;
                b.id = r.getLong(Plumbing.B_BIDDER);
            }
            if (!r.isNullAt(Plumbing.B_AUCTION)) {
                kind |= 2;
                b.n0 = r.getLong(Plumbing.B_AUCTION);
            }
            int minute = (int) (Math.floorMod(ts, DAY_MS) / 60_000L);
            b.info = (minute << 8) | (kind << 4) | mask;
            // only the named channels repeat (key, id, rank) often enough within a subtask to be worth a probe
            if (key >= 0 && keyCode(key) < 16) {
                int add = mask > 0 ? 1 | (1 << mask) : 1;
                long kb = key << 1;
                int hb = (kind & 1) == 0 ? -1 : probe(kb, b.id);
                int ha = (kind & 2) == 0 ? -1 : probe(kb | 1, b.n0);
                boolean coverB = hb < 0 || (cKey[hb] == kb && cId[hb] == b.id && (cBits[hb] & add) == add);
                boolean coverA = ha < 0 || (cKey[ha] == (kb | 1) && cId[ha] == b.n0 && (cBits[ha] & add) == add);
                if (coverB && coverA) {
                    pend(key, mask, minute);
                    return;
                }
                if (hb >= 0) {
                    remember(hb, kb, b.id, add);
                }
                if (ha >= 0) {
                    remember(ha, kb | 1, b.n0, add);
                }
            }
            output.collect(outRec);
        }

        private static int probe(long k, long id) {
            return MaskTable.mix(id * 0x9E3779B97F4A7C15L + k) & (CACHE - 1);
        }

        private void remember(int h, long k, long id, int add) {
            if (cKey[h] == k && cId[h] == id) {
                cBits[h] |= add;
            } else {
                cKey[h] = k;
                cId[h] = id;
                cBits[h] = (byte) add;
            }
        }

        private void pend(long key, int mask, int minute) {
            long[] t = pKey;
            int m = t.length - 1;
            int i = MaskTable.mix(key) & m;
            // stored keys are key + 1, so 0 marks an empty slot
            while (t[i] != 0 && t[i] != key + 1) {
                i = (i + 1) & m;
            }
            if (t[i] == 0) {
                t[i] = key + 1;
                pMin[i] = minute;
                pUsed[pN++] = i;
            } else if (minute > pMin[i]) {
                pMin[i] = minute;
            }
            pc[0][i]++;
            if (mask > 0) {
                pc[mask][i]++;
            }
            if (pN == PEND) {
                flush();
            }
        }

        private void flush() {
            B b = out;
            for (int j = 0; j < pN; j++) {
                int i = pUsed[j];
                b.key = pKey[i] - 1;
                b.skey = null;
                b.day = (int) (b.key >>> 32);
                b.info = (pMin[i] << 8) | 64;
                b.id = pc[0][i];
                b.n0 = pc[1][i];
                b.c2 = pc[2][i];
                b.c3 = pc[3][i];
                output.collect(outRec);
                pKey[i] = 0;
                pc[0][i] = 0;
                pc[1][i] = 0;
                pc[2][i] = 0;
                pc[3][i] = 0;
            }
            pN = 0;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            flush();
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            super.prepareSnapshotPreBarrier(checkpointId);
            flush();
        }

        @Override
        public void endInput() {
            flush();
        }
    }

    /**
     * Open-addressing id -> mask table, one long per slot: (id << 4) | mask (0 = empty; a present id always has
     * bit 0). Ids outside [-2^59, 2^59) go to an exact fallback map.
     */
    static final class MaskTable {
        private static final long LIM = 1L << 59;
        /** Largest id ever ORed into a dense part: 2^28 ids (128 MB) per table. */
        static final long DMAX = 1L << 28;
        long[] slots = new long[16];
        int size;
        HashMap<Long, Integer> big;
        /**
         * Dense part, once the table is dense enough (one nibble per id in [0, 16 * dense.length)): ids of the named
         * channels are dense and recent, so a nibble array beats hashing them (no miss per new id, no rehash).
         */
        long[] dense;
        /** Ids moved into the dense part when it was created (to size its growth); maxId the largest hashed id. */
        int denseN;
        long maxId = -1;
        /** A named channel's table: dense from its first id (their ids are dense, and there are only four). */
        boolean hot;

        /** Home slot: 16 consecutive ids share a block of slots, so dense recent ids stay in a few cache lines. */
        int slot(long id) {
            return (mix(id >>> 4) << 4) | ((int) id & 15);
        }

        static int mix(long x) {
            x *= 0x9E3779B97F4A7C15L;
            return (int) (x ^ (x >>> 29) ^ (x >>> 47));
        }

        int get(long id) {
            if (dense != null && id >= 0 && id < ((long) dense.length << 4)) {
                return (int) (dense[(int) (id >>> 4)] >>> (((int) id & 15) << 2)) & 15;
            }
            if (id >= LIM || id < -LIM) {
                Integer v = big == null ? null : big.get(id);
                return v == null ? 0 : v;
            }
            long[] t = slots;
            int m = t.length - 1;
            for (int i = slot(id) & m; ; i = (i + 1) & m) {
                long v = t[i];
                if (v == 0) {
                    return 0;
                }
                if ((v >> 4) == id) {
                    return (int) (v & 15);
                }
            }
        }

        /** ORs add into id's mask; returns the old mask. */
        int or(long id, int add) {
            long[] d = dense;
            if (d == null && hot && id >= 0 && id < DMAX) {
                toDense();
                d = dense;
            }
            if (d != null && id >= 0 && id < ((long) d.length << 4)) {
                int w = (int) (id >>> 4);
                int sh = ((int) id & 15) << 2;
                long v = d[w];
                d[w] = v | ((long) add << sh);
                int old = (int) (v >>> sh) & 15;
                if (old == 0) {
                    denseN++;
                }
                return old;
            }
            if (d != null && id >= 0 && id < DMAX) {
                long need = (id >>> 4) + 1;
                // grow the dense part only while it stays denser than the hash table would be
                if (hot || need * 8 <= (long) (size + denseN + 1024) * 11 * 2) {
                    int n = d.length;
                    while (n < need) {
                        n <<= 1;
                    }
                    dense = java.util.Arrays.copyOf(d, n);
                    return or(id, add);
                }
            }
            if (id > maxId && id < DMAX) {
                maxId = id;
            }
            if (id >= LIM || id < -LIM) {
                if (big == null) {
                    big = new HashMap<>();
                }
                Integer v = big.get(id);
                int old = v == null ? 0 : v;
                big.put(id, old | add);
                return old;
            }
            long[] t = slots;
            int m = t.length - 1;
            int i = slot(id) & m;
            for (; ; i = (i + 1) & m) {
                long v = t[i];
                if (v == 0) {
                    break;
                }
                if ((v >> 4) == id) {
                    t[i] = v | add;
                    return (int) (v & 15);
                }
            }
            t[i] = (id << 4) | add;
            if (++size * 10 > t.length * 7) {
                grow();
            }
            return 0;
        }

        private void grow() {
            if (dense == null && size >= 4096 && maxId >= 0 && maxId < DMAX
                && ((maxId >>> 4) + 1) * 8 <= (long) size * 11) {
                toDense();
                return;
            }
            long[] o = slots;
            long[] t = new long[o.length * 2];
            int m = t.length - 1;
            for (long v : o) {
                if (v != 0) {
                    int i = slot(v >> 4) & m;
                    while (t[i] != 0) {
                        i = (i + 1) & m;
                    }
                    t[i] = v;
                }
            }
            slots = t;
        }

        /** Moves every id in [0, maxId] into a new dense part, and rehashes the rest. */
        private void toDense() {
            int n = 16;
            while (n < (Math.max(maxId, 0) >>> 4) + 1) {
                n <<= 1;
            }
            long[] d = new long[n];
            long[] o = slots;
            int rest = 0;
            for (long v : o) {
                if (v != 0) {
                    long id = v >> 4;
                    if (id >= 0 && id <= maxId) {
                        d[(int) (id >>> 4)] |= (v & 15) << (((int) id & 15) << 2);
                        denseN++;
                    } else {
                        rest++;
                    }
                }
            }
            int cap = 16;
            while (cap * 7 < rest * 10 + 70) {
                cap <<= 1;
            }
            long[] t = new long[cap];
            int m = cap - 1;
            for (long v : o) {
                if (v != 0) {
                    long id = v >> 4;
                    if (!(id >= 0 && id <= maxId)) {
                        int i = slot(id) & m;
                        while (t[i] != 0) {
                            i = (i + 1) & m;
                        }
                        t[i] = v;
                    }
                }
            }
            slots = t;
            size = rest;
            dense = d;
        }
    }

    /** Open-addressing map from a non-negative numeric key to its summary. */
    static final class KeyMap {
        long[] keys = new long[64];
        K[] vals = new K[64];
        int size;

        K get(long key) {
            long[] t = keys;
            int m = t.length - 1;
            for (int i = MaskTable.mix(key) & m; ; i = (i + 1) & m) {
                K v = vals[i];
                if (v == null || t[i] == key) {
                    return v;
                }
            }
        }

        void put(long key, K k) {
            long[] t = keys;
            int m = t.length - 1;
            int i = MaskTable.mix(key) & m;
            while (vals[i] != null && t[i] != key) {
                i = (i + 1) & m;
            }
            if (vals[i] == null) {
                size++;
            }
            t[i] = key;
            vals[i] = k;
            if (size * 2 > t.length) {
                long[] ok = keys;
                K[] ov = vals;
                keys = new long[ok.length * 2];
                vals = new K[ok.length * 2];
                size = 0;
                for (int j = 0; j < ok.length; j++) {
                    if (ov[j] != null) {
                        put(ok[j], ov[j]);
                    }
                }
            }
        }
    }

    /** The Stage-3 summary of one (channel, day). */
    static final class K {
        String channel;
        String dayStr;
        int day;
        long code;
        int kg;
        int minute = -1;
        final long[] c = new long[12];
        final MaskTable bidders = new MaskTable();
        final MaskTable auctions = new MaskTable();
        boolean dirty;
        /** Per kind (1, 2): the ids whose mask changed since the last checkpoint, and the next segment number. */
        final long[][] log = {null, new long[8], new long[8]};
        /** Ids outside +-2^59 (rare): kept apart, since log entries pack (id << 4) | bits. */
        long[][] bigIds;
        byte[][] bigBits;
        final int[] bigN = new int[3];
        final int[] logN = new int[3];
        final long[] seq = new long[3];
        boolean logged;

        /** The Flink key (non-negative numeric key, or -1 when keyed by its string). */
        long key;

        int pending(int kind) {
            return logN[kind] + bigN[kind];
        }

        void append(int kind, long v, int bits) {
            if (v >= MaskTable.LIM || v < -MaskTable.LIM) {
                if (bigIds == null) {
                    bigIds = new long[3][8];
                    bigBits = new byte[3][8];
                }
                if (bigN[kind] == bigIds[kind].length) {
                    bigIds[kind] = java.util.Arrays.copyOf(bigIds[kind], bigN[kind] * 2);
                    bigBits[kind] = java.util.Arrays.copyOf(bigBits[kind], bigN[kind] * 2);
                }
                bigBits[kind][bigN[kind]] = (byte) bits;
                bigIds[kind][bigN[kind]++] = v;
                return;
            }
            long[] l = log[kind];
            if (logN[kind] == l.length) {
                l = log[kind] = java.util.Arrays.copyOf(l, l.length * 2);
            }
            l[logN[kind]++] = (v << 4) | bits;
        }
    }

    static final class PerDay extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<B, RowData>, BoundedOneInput {
        /** Keys with a numeric code, and the rest by key string. */
        private transient KeyMap byNum;
        private transient HashMap<String, K> byKey;
        private transient HashMap<Long, K> byCode;
        private transient ArrayList<K> dirty;
        private transient ArrayList<K> logged;
        /** Days up to this one (epoch day) are retired: the watermark has passed their end. */
        private transient long retiredDay;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            byNum = new KeyMap();
            byKey = new HashMap<>();
            byCode = new HashMap<>();
            dirty = new ArrayList<>();
            logged = new ArrayList<>();
            retiredDay = Long.MIN_VALUE;
            st = OwnedState.create(this, "per-day", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == -1) {
                        out.writeLong(retiredDay);
                        return true;
                    }
                    K k = byCode.get(part >>> 2);
                    if (k == null) {
                        return false;
                    }
                    int kind = (int) (part & 3);
                    if (kind == 0) {
                        out.writeInt(k.minute);
                        for (int i = 0; i < 12; i++) {
                            out.writeLong(k.c[i]);
                        }
                        return true;
                    }
                    // the key's log segment of this checkpoint: ids changed since the last one, with their masks
                    // ids whose mask gained bits since the last checkpoint, with those bits (restore ORs them):
                    // varint (zigzag(delta) << 4 | bits), or varint 0, varint zigzag(delta), bits for a large delta
                    int n = k.logN[kind];
                    int nb = k.bigN[kind];
                    long[] l = k.log[kind];
                    out.writeInt(n + nb);
                    long prev = 0;
                    for (int j = 0; j < n + nb; j++) {
                        long x = j < n ? l[j] >> 4 : k.bigIds[kind][j - n];
                        int bits = j < n ? (int) (l[j] & 15) : k.bigBits[kind][j - n];
                        long d = x - prev;
                        prev = x;
                        d = (d << 1) ^ (d >> 63);
                        if ((d >>> 59) == 0) {
                            writeVar(out, (d << 4) | bits);
                        } else {
                            out.writeByte(0);
                            writeVar(out, d);
                            out.writeByte(bits);
                        }
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == -1) {
                        retiredDay = Math.max(retiredDay, in.readLong());
                        return;
                    }
                    long code = part >>> 2;
                    K k = byCode.get(code);
                    if (k == null) {
                        k = new K();
                        k.code = code;
                        k.kg = kg;
                        byCode.put(code, k);
                    }
                    int kind = (int) (part & 3);
                    if (kind == 0) {
                        k.minute = in.readInt();
                        for (int i = 0; i < 12; i++) {
                            k.c[i] = in.readLong();
                        }
                        return;
                    }
                    MaskTable t = kind == 1 ? k.bidders : k.auctions;
                    k.seq[kind] = Math.max(k.seq[kind], id + 1);
                    int n = in.readInt();
                    long prev = 0;
                    for (int j = 0; j < n; j++) {
                        long d = readVar(in);
                        int bits = (int) (d & 15);
                        if (bits == 0) {
                            d = readVar(in);
                            bits = in.readUnsignedByte();
                        } else {
                            d >>>= 4;
                        }
                        prev += (d >>> 1) ^ -(d & 1);
                        t.or(prev, bits);
                    }
                }
            });
            for (K k : byCode.values()) {
                String key = st.string(k.code);
                int bar = key.lastIndexOf('|');
                k.dayStr = key.substring(bar + 1);
                String ch = key.substring(0, bar);
                k.channel = ch.equals(NULL_CHANNEL) ? null : ch;
                k.day = (int) LocalDate.parse(k.dayStr).toEpochDay();
                index(k, key);
            }
        }

        private void index(K k, String key) {
            k.key = encodeKey(k.channel, k.day);
            if (k.key >= 0 && keyCode(k.key) < 16) {
                k.bidders.hot = true;
                k.auctions.hot = true;
            }
            if (k.key >= 0) {
                byNum.put(k.key, k);
            } else {
                byKey.put(key, k);
            }
        }

        private static void writeVar(DataOutputView out, long d) throws IOException {
            while ((d & ~0x7FL) != 0) {
                out.writeByte((int) ((d & 0x7F) | 0x80));
                d >>>= 7;
            }
            out.writeByte((int) d);
        }

        private static long readVar(DataInputView in) throws IOException {
            long d = 0;
            int shift = 0;
            int x;
            do {
                x = in.readUnsignedByte();
                d |= (long) (x & 0x7F) << shift;
                shift += 7;
            } while ((x & 0x80) != 0);
            return d;
        }

        /** No per-record key context: a known key's entries are marked with changedIn(k.kg, ...). */
        @Override
        public void setKeyContextElement(StreamRecord<B> record) {
        }

        @Override
        public void processElement(StreamRecord<B> rec) throws Exception {
            B b = rec.getValue();
            if (b.day <= retiredDay) {
                throw new IllegalStateException("guard: bd: bid of day " + LocalDate.ofEpochDay(b.day)
                    + " arrived after the watermark passed the end of that day (key retired)");
            }
            K k = b.key >= 0 ? byNum.get(b.key) : byKey.get(b.skey);
            if (k == null) {
                // the key context is set only here (see setKeyContextElement): st.code needs the key's key group
                setCurrentKey(b.key);
                k = new K();
                String key;
                if (b.key >= 0) {
                    k.channel = channelName(keyCode(b.key));
                    k.dayStr = LocalDate.ofEpochDay(b.day).toString();
                    key = keyString(k.channel, k.dayStr);
                } else {
                    key = b.skey;
                    int bar = key.lastIndexOf('|');
                    String ch = key.substring(0, bar);
                    k.channel = ch.equals(NULL_CHANNEL) ? null : ch;
                    k.dayStr = key.substring(bar + 1);
                }
                k.code = st.code(key);
                k.kg = st.currentKeyGroup();
                k.day = b.day;
                index(k, key);
                byCode.put(k.code, k);
            }
            int info = b.info;
            int mask = info & 15;
            int minute = info >>> 8;
            if ((info & 64) != 0) {
                long[] c = k.c;
                c[0] += b.id;
                c[1] += b.n0;
                c[2] += b.c2;
                c[3] += b.c3;
                if (minute > k.minute) {
                    k.minute = minute;
                }
                if (!k.dirty) {
                    k.dirty = true;
                    dirty.add(k);
                    st.changedIn(k.kg, k.code << 2, 0);
                }
                return;
            }
            long[] c = k.c;
            long p = k.code << 2;
            c[0]++;
            int add = 1;
            if (mask > 0) {
                c[mask]++;
                add |= 1 << mask;
            }
            if (minute > k.minute) {
                k.minute = minute;
            }
            if ((info & 16) != 0) {
                int fresh = add & ~k.bidders.or(b.id, add);
                if (fresh != 0) {
                    count(c, 4, fresh);
                    log(k, 1, b.id, fresh);
                }
            }
            if ((info & 32) != 0) {
                int fresh = add & ~k.auctions.or(b.n0, add);
                if (fresh != 0) {
                    count(c, 8, fresh);
                    log(k, 2, b.n0, fresh);
                }
            }
            if (!k.dirty) {
                k.dirty = true;
                dirty.add(k);
                st.changedIn(k.kg, p, 0);
            }
        }

        /** Appends a mask change to the key's log segment of this checkpoint (one OwnedState entry per segment). */
        private void log(K k, int kind, long id, int bits) {
            if (k.pending(kind) == 0) {
                st.changedIn(k.kg, (k.code << 2) | kind, k.seq[kind]);
                if (!k.logged) {
                    k.logged = true;
                    logged.add(k);
                }
            }
            k.append(kind, id, bits);
        }

        private static void count(long[] c, int base, int fresh) {
            for (int bit = 0; bit < 4; bit++) {
                if ((fresh & (1 << bit)) != 0) {
                    c[base + bit]++;
                }
            }
        }

        private void emit(K k) {
            Object[] f = new Object[15];
            f[0] = k.channel == null ? null : StringData.fromString(k.channel);
            f[1] = StringData.fromString(k.dayStr);
            f[2] = StringData.fromString(String.format("%02d:%02d", k.minute / 60, k.minute % 60));
            for (int i = 0; i < 12; i++) {
                f[3 + i] = k.c[i];
            }
            output.collect(new StreamRecord<>(GenericRowData.of(f)));
        }

        private void flush() {
            for (K k : dirty) {
                if (k.dirty) {
                    emit(k);
                    k.dirty = false;
                }
            }
            dirty.clear();
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long wm = mark.getTimestamp();
            long newRetired = Math.floorDiv(wm, DAY_MS) - 1;
            if (wm == Long.MAX_VALUE) {
                newRetired = Long.MAX_VALUE;
            }
            if (newRetired > retiredDay) {
                // emit the final row of every key of a day that has ended, then drop its state
                for (Iterator<K> it = byCode.values().iterator(); it.hasNext(); ) {
                    K k = it.next();
                    if (k.day <= newRetired) {
                        if (k.dirty) {
                            emit(k);
                            k.dirty = false;
                        }
                        it.remove();
                        long p = k.code << 2;
                        st.dropPartIn(k.kg, p);
                        st.dropPartIn(k.kg, p | 1);
                        st.dropPartIn(k.kg, p | 2);
                    }
                }
                retiredDay = newRetired;
                byNum = new KeyMap();
                byKey = new HashMap<>();
                for (K k : byCode.values()) {
                    index(k, keyString(k.channel, k.dayStr));
                }
                for (int kg = st.keyGroups().getStartKeyGroup(); kg <= st.keyGroups().getEndKeyGroup(); kg++) {
                    st.changedIn(kg, -1, 0);
                }
            }
            super.processWatermark(mark);
        }

        @Override
        public void endInput() {
            flush();
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            super.prepareSnapshotPreBarrier(checkpointId);
            flush();
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
            for (K k : logged) {
                for (int kind = 1; kind <= 2; kind++) {
                    if (k.pending(kind) > 0) {
                        k.logN[kind] = 0;
                        k.bigN[kind] = 0;
                        k.seq[kind]++;
                    }
                }
                k.logged = false;
            }
            logged.clear();
        }
    }
}
