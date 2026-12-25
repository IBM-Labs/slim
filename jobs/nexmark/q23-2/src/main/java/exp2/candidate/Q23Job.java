// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Nexmark q23 (bids joined with their bidder and with the auctions that bidder sells), see q23.sql.
 *
 * <p>One keyed operator, keyed by person id (= bid.bidder = auction.seller), implementing the Stage-3 summary in the
 * Stage-4 layout: bids and auctions as compact byte[] entries in managed MapState under a per-key sequence number
 * (a put, no read and no merge operand), the
 * person in a managed ValueState slot (unique_person: one slot per key, which is also the guard), and a heap key
 * index (person id -> hasPerson and the bid/auction counts, open addressing per key group, snapshotted through
 * OwnedState) that lets a record skip every state read when the other sides are empty. The (channel, url) pair of a
 * bid is a code from OwnedState's dictionary. Nothing is retired: the join has no time predicate.
 *
 * <p>Output: append-only stream, columns as in q23.sql.
 */
public final class Q23Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"bidder", "price", "channel", "url", "bid_extra", "person_id", "name", "emailAddress",
            "creditCard", "city", "state", "person_extra", "itemName", "description", "initialBid", "reserve",
            "auction_dateTime", "expires", "seller", "category", "auction_extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(),
            Plumbing.varchar(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(),
            Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(),
            new BigIntType(), new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(),
            new BigIntType(), Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<RowData> rows = Plumbing.events(env, a)
            .map(new Project())
            .returns(projType())
            .name("project")
            .keyBy(t -> t.f0, Types.LONG)
            .transform("join", InternalTypeInfo.of(OUT), new Join());

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    /** The person id an event joins on: person id, bid bidder, or auction seller. */
    static long personKey(RowData e) {
        switch (e.getInt(Plumbing.EVENT_TYPE)) {
            case Plumbing.PERSON:
                return e.getRow(Plumbing.PERSON_ROW, 8).getLong(Plumbing.P_ID);
            case Plumbing.AUCTION:
                return e.getRow(Plumbing.AUCTION_ROW, 10).getLong(Plumbing.A_SELLER);
            default:
                return e.getRow(Plumbing.BID_ROW, 7).getLong(Plumbing.B_BIDDER);
        }
    }

    static TupleTypeInfo<Tuple2<Long, byte[]>> projType() {
        return new TupleTypeInfo<>(Types.LONG, PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);
    }

    /**
     * Projection before the shuffle, chained to the source: (person id, payload). Payload byte 0 is the event type,
     * then the columns the summary keeps (Stage 3): person and auction in their stored encoding, the bid as price,
     * channel, url, extra (channel/url are coded in the keyed operator, whose key group owns the code).
     */
    static final class Project implements MapFunction<RowData, Tuple2<Long, byte[]>> {
        private transient DataOutputSerializer buf;

        @Override
        public Tuple2<Long, byte[]> map(RowData e) throws Exception {
            if (buf == null) buf = new DataOutputSerializer(1024);
            buf.clear();
            long key;
            switch (e.getInt(Plumbing.EVENT_TYPE)) {
                case Plumbing.PERSON: {
                    RowData p = e.getRow(Plumbing.PERSON_ROW, 8);
                    key = p.getLong(Plumbing.P_ID);
                    buf.writeByte(Plumbing.PERSON);
                    Join.encodePerson(buf, p);
                    break;
                }
                case Plumbing.AUCTION: {
                    RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                    key = a.getLong(Plumbing.A_SELLER);
                    buf.writeByte(Plumbing.AUCTION);
                    Join.encodeAuction(buf, a);
                    break;
                }
                default: {
                    RowData b = e.getRow(Plumbing.BID_ROW, 7);
                    key = b.getLong(Plumbing.B_BIDDER);
                    buf.writeByte(Plumbing.BID);
                    Join.writeVarLong(buf, b.getLong(Plumbing.B_PRICE));
                    Join.writeStr(buf, b.getString(Plumbing.B_CHANNEL));
                    Join.writeStr(buf, b.getString(Plumbing.B_URL));
                    Join.writeStr(buf, b.getString(Plumbing.B_EXTRA));
                }
            }
            return Tuple2.of(key, buf.getCopyOfBuffer());
        }
    }

    /**
     * Key index entry, packed in a long: bit 0 hasPerson, bits 1-31 the number of bids, bits 32-63 the number of
     * auctions. The counts are also the next sequence number of the key's bid/auction MapState entries.
     */
    static final long HAS_PERSON = 1L;

    static int bidCount(long f) {
        return (int) ((f >>> 1) & 0x7FFFFFFFL);
    }

    static int aucCount(long f) {
        return (int) (f >>> 32);
    }

    /** Open-addressing long -> long map (no removals: nothing is retired). */
    static final class LongLongMap {
        long[] keys = new long[64];
        long[] vals = new long[64];
        long[] heads = new long[64];
        boolean[] used = new boolean[64];
        int size;

        private static int mix(long k) {
            long h = k * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        /** Slot of k, or -1. */
        int find(long k) {
            int m = keys.length - 1;
            for (int i = mix(k) & m; used[i]; i = (i + 1) & m) {
                if (keys[i] == k) return i;
            }
            return -1;
        }

        long get(long k) {
            int i = find(k);
            return i < 0 ? 0 : vals[i];
        }

        long head(long k) {
            int i = find(k);
            return i < 0 ? 0 : heads[i];
        }

        void put(long k, long v) {
            put(k, v, head(k));
        }

        void put(long k, long v, long h) {
            int m = keys.length - 1;
            int i = mix(k) & m;
            for (; used[i]; i = (i + 1) & m) {
                if (keys[i] == k) {
                    vals[i] = v;
                    heads[i] = h;
                    return;
                }
            }
            used[i] = true;
            keys[i] = k;
            vals[i] = v;
            heads[i] = h;
            if (++size * 2 > keys.length) grow();
        }

        private void grow() {
            long[] ok = keys;
            long[] ov = vals;
            long[] oh = heads;
            boolean[] ou = used;
            keys = new long[ok.length * 2];
            vals = new long[ok.length * 2];
            heads = new long[ok.length * 2];
            used = new boolean[ok.length * 2];
            size = 0;
            for (int i = 0; i < ok.length; i++) {
                if (ou[i]) put(ok[i], ov[i], oh[i]);
            }
        }
    }

    /**
     * Append-only bid store of one key group: 64 KB pages, each record [8-byte pointer to the key's previous bid]
     * [varint length][stored bid]. A pointer is (page << 32 | offset). Pages are the OwnedState entries (part 1); only
     * the page being filled changes, so a checkpoint writes at most one partial page per key group.
     */
    static final class Arena {
        static final int PAGE = 1 << 16;
        byte[][] pages = new byte[8][];
        int[] used = new int[8];
        int n;

        /** Appends a record, returns its pointer; the caller marks page {@code (int) (ptr >>> 32)} changed. */
        long append(long prev, byte[] src, int len) {
            int need = 8 + 5 + len;
            if (n == 0 || used[n - 1] + need > pages[n - 1].length) newPage(Math.max(PAGE, need));
            int p = n - 1;
            byte[] pg = pages[p];
            int off = used[p];
            int o = off;
            for (int i = 56; i >= 0; i -= 8) pg[o++] = (byte) (prev >>> i);
            int v = len;
            while ((v & ~0x7F) != 0) {
                pg[o++] = (byte) ((v & 0x7F) | 0x80);
                v >>>= 7;
            }
            pg[o++] = (byte) v;
            System.arraycopy(src, 0, pg, o, len);
            used[p] = o + len;
            return ((long) p << 32) | off;
        }

        private void newPage(int size) {
            ensure(n + 1);
            pages[n] = new byte[size];
            used[n] = 0;
            n++;
        }

        private void ensure(int c) {
            if (c > pages.length) {
                int m = Math.max(c, pages.length * 2);
                pages = Arrays.copyOf(pages, m);
                used = Arrays.copyOf(used, m);
            }
        }

        void restorePage(int p, byte[] data, int len) {
            ensure(p + 1);
            byte[] pg = new byte[Math.max(PAGE, len)];
            System.arraycopy(data, 0, pg, 0, len);
            pages[p] = pg;
            used[p] = len;
            if (p + 1 > n) n = p + 1;
        }
    }

    /** Keyed by person id. */
    static final class Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Tuple2<Long, byte[]>, RowData> {
        private transient ValueState<byte[]> person;
        private transient Arena[] arenas;
        private transient MapState<Integer, byte[]> auctions;
        private transient LongLongMap[] index;
        private transient int kgStart;
        private transient OwnedState st;
        private transient DataOutputSerializer buf;
        private transient DataInputDeserializer in;
        private transient StreamRecord<RowData> outRec;
        private transient byte[] curBuf;
        /**
         * Read cache (not state): decoded person and auctions of keys that have both, loaded from the managed state on
         * a miss and appended to on every new auction, so it always equals what the state holds. Cleared when full.
         */
        private transient java.util.HashMap<Long, Hot> hot;

        static final int HOT_MAX = 20_000;

        static final class Hot {
            Object[] person;
            ArrayList<Object[]> auctions = new ArrayList<>();
        }

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            person = getKeyedStateStore().getState(
                new ValueStateDescriptor<>("person", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
            auctions = getKeyedStateStore().getMapState(new MapStateDescriptor<>("auctions", Types.INT,
                PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
            buf = new DataOutputSerializer(1024);
            in = new DataInputDeserializer();
            outRec = new StreamRecord<>(null);
            hot = new java.util.HashMap<>();
            org.apache.flink.runtime.state.KeyGroupRange r =
                org.apache.flink.runtime.state.KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                    Plumbing.MAX_PARALLELISM, getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            kgStart = r.getStartKeyGroup();
            index = new LongLongMap[r.getNumberOfKeyGroups()];
            for (int i = 0; i < index.length; i++) index[i] = new LongLongMap();
            cacheKey = new byte[index.length << CACHE_BITS][];
            cacheCode = new long[index.length << CACHE_BITS];
            arenas = new Arena[index.length];
            for (int i = 0; i < arenas.length; i++) arenas[i] = new Arena();
            st = OwnedState.create(this, "keyIndex", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, org.apache.flink.core.memory.DataOutputView out)
                    throws IOException {
                    if (part == 1) {
                        Arena ar = arenas[kg - kgStart];
                        int p = (int) id;
                        if (p >= ar.n) return false;
                        out.writeInt(ar.used[p]);
                        out.write(ar.pages[p], 0, ar.used[p]);
                        return true;
                    }
                    LongLongMap m = index[kg - kgStart];
                    int i = m.find(id);
                    if (i < 0) return false;
                    out.writeLong(m.vals[i]);
                    out.writeLong(m.heads[i]);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, org.apache.flink.core.memory.DataInputView in)
                    throws IOException {
                    if (part == 1) {
                        int len = in.readInt();
                        byte[] d = new byte[len];
                        in.readFully(d);
                        arenas[kg - kgStart].restorePage((int) id, d, len);
                        return;
                    }
                    long f = in.readLong();
                    index[kg - kgStart].put(id, f, in.readLong());
                }
            });
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void processElement(StreamRecord<Tuple2<Long, byte[]>> rec) throws Exception {
            Tuple2<Long, byte[]> t = rec.getValue();
            long id = t.f0;
            byte[] x = t.f1;
            int kgi = st.currentKeyGroup() - kgStart;
            LongLongMap idx = index[kgi];
            int slot = idx.find(id);
            long f = slot < 0 ? 0 : idx.vals[slot];
            long head = slot < 0 ? 0 : idx.heads[slot];
            int nb = bidCount(f), na = aucCount(f);
            switch (x[0]) {
                case Plumbing.PERSON: {
                    if ((f & HAS_PERSON) != 0) {
                        throw new IllegalStateException("guard: unique_person: second person with id " + id);
                    }
                    person.update(x);
                    idx.put(id, f | HAS_PERSON, head);
                    st.changed(0, id);
                    if (nb != 0 && na != 0) {
                        Object[] pf = decodePerson(x);
                        List<Object[]> as = new ArrayList<>();
                        for (byte[] ab : load(auctions, na)) as.add(decodeAuction(ab));
                        for (Object[] bf : bidsOf(arenas[kgi], head, nb)) {
                            for (Object[] af : as) emit(id, bf, pf, af);
                        }
                    }
                    break;
                }
                case Plumbing.AUCTION: {
                    auctions.put(na, x);
                    idx.put(id, f + (1L << 32), head);
                    st.changed(0, id);
                    Hot h = hot.get(id);
                    Object[] af = null;
                    if (h != null) {
                        af = decodeAuction(x);
                        h.auctions.add(af);
                    }
                    if ((f & HAS_PERSON) != 0 && nb != 0) {
                        Object[] pf = h != null ? h.person : decodePerson(person.value());
                        if (af == null) af = decodeAuction(x);
                        for (Object[] bf : bidsOf(arenas[kgi], head, nb)) emit(id, bf, pf, af);
                    }
                    break;
                }
                default: {
                    int len = storeBid(x);
                    long ptr = arenas[kgi].append(head, buf.getSharedBuffer(), len);
                    idx.put(id, f + 2L, ptr);
                    st.changed(0, id);
                    st.changed(1, ptr >>> 32);
                    if ((f & HAS_PERSON) != 0 && na != 0) {
                        Hot h = hot.get(id);
                        if (h == null) {
                            if (hot.size() >= HOT_MAX) hot.clear();
                            h = new Hot();
                            h.person = decodePerson(person.value());
                            for (byte[] ab : load(auctions, na)) h.auctions.add(decodeAuction(ab));
                            hot.put(id, h);
                        }
                        Object[] bf = decodeBid(buf.getSharedBuffer(), 0, len);
                        Object[] pf = h.person;
                        for (int i = 0, n = h.auctions.size(); i < n; i++) emit(id, bf, pf, h.auctions.get(i));
                    }
                }
            }
        }

        /**
         * The n entries of a per-key sequence map (keys 0..n-1, never removed). Small n: point gets, which avoid
         * creating and seeking a RocksDB iterator; large n: one iterator scan.
         */
        private static Iterable<byte[]> load(MapState<Integer, byte[]> m, int n) throws Exception {
            if (n > POINT_MAX) return m.values();
            List<byte[]> r = new ArrayList<>(n);
            for (int i = 0; i < n; i++) r.add(m.get(i));
            return r;
        }

        static final int POINT_MAX = 16;

        /** The nb bids of a key, newest first, following the arena's back pointers from head. */
        private List<Object[]> bidsOf(Arena ar, long ptr, int nb) throws IOException {
            List<Object[]> r = new ArrayList<>(nb);
            for (int k = 0; k < nb; k++) {
                byte[] pg = ar.pages[(int) (ptr >>> 32)];
                int o = (int) ptr;
                long prev = 0;
                for (int i = 0; i < 8; i++) prev = (prev << 8) | (pg[o++] & 0xFF);
                int v = 0, sh = 0, b;
                do {
                    b = pg[o++];
                    v |= (b & 0x7F) << sh;
                    sh += 7;
                } while ((b & 0x80) != 0);
                r.add(decodeBid(pg, o, v));
                ptr = prev;
            }
            return r;
        }

        /**
         * Projected bid -> stored bid in buf (returns its length): price, code of (channel, url), extra (6 bits per
         * char when every char is in [72, 136), as Nexmark's are, else raw).
         */
        private int storeBid(byte[] x) throws IOException {
            curBuf = x;
            in.setBuffer(x, 1, x.length - 1);
            long price = readVarLong(in);
            int cs = in.getPosition();
            in.skipBytesToRead(readVarInt(in));
            in.skipBytesToRead(readVarInt(in));
            int ce = in.getPosition();
            int n = readVarInt(in);
            int es = in.getPosition();
            buf.clear();
            writeVarLong(buf, price);
            writeVarLong(buf, codeOf(x, cs, ce));
            boolean pack = true;
            for (int i = es; i < es + n; i++) {
                int c = x[i] & 0xFF;
                if (c < 72 || c >= 136) {
                    pack = false;
                    break;
                }
            }
            if (!pack) {
                writeVarInt(buf, n << 1);
                buf.write(x, es, n);
            } else {
                writeVarInt(buf, (n << 1) | 1);
                int acc = 0, bits = 0;
                for (int i = es; i < es + n; i++) {
                    acc = (acc << 6) | ((x[i] & 0xFF) - 72);
                    bits += 6;
                    if (bits >= 8) {
                        bits -= 8;
                        buf.writeByte(acc >>> bits);
                        acc &= (1 << bits) - 1;
                    }
                }
                if (bits > 0) buf.writeByte(acc << (8 - bits));
            }
            return buf.length();
        }

        /**
         * st.code of the (channel, url) pair encoded in x[s, e), through a small per-key-group cache of st.code's own
         * answers (derived, not state: a restore starts it empty and refills it from the dictionary).
         */
        private long codeOf(byte[] x, int s, int e) throws IOException {
            int h = 1;
            for (int i = s; i < e; i++) h = 31 * h + x[i];
            int kgi = st.currentKeyGroup() - kgStart;
            int slot = (kgi << CACHE_BITS) | ((h ^ (h >>> 16)) & ((1 << CACHE_BITS) - 1));
            byte[] c = cacheKey[slot];
            if (c != null && c.length == e - s && Arrays.equals(c, 0, c.length, x, s, e)) return cacheCode[slot];
            in.setBuffer(x, s, e - s);
            String ch = readJStr();
            String url = readJStr();
            long code = st.code(ch + '\u0000' + url);
            cacheKey[slot] = Arrays.copyOfRange(x, s, e);
            cacheCode[slot] = code;
            return code;
        }

        static final int CACHE_BITS = 4;
        private transient byte[][] cacheKey;
        private transient long[] cacheCode;

        private String readJStr() throws IOException {
            int n = readVarInt(in);
            int p = in.getPosition();
            in.skipBytesToRead(n);
            return new String(curBuf, p, n, StandardCharsets.UTF_8);
        }

        private void emit(long id, Object[] b, Object[] p, Object[] a) {
            GenericRowData r = GenericRowData.of(
                id, b[0], b[1], b[2], b[3],
                id, p[0], p[1], p[2], p[3], p[4], p[5],
                a[0], a[1], a[2], a[3], a[4], a[5],
                id, a[6], a[7]);
            output.collect(outRec.replace(r));
        }

        // ---- encodings (Stage 4) ----

        static void writeStr(DataOutputSerializer o, StringData s) throws IOException {
            byte[] u = s.toBytes();
            writeVarInt(o, u.length);
            o.write(u);
        }

        private StringData readStr() throws IOException {
            int n = readVarInt(in);
            byte[] u = new byte[n];
            in.readFully(u);
            return StringData.fromBytes(u);
        }

        static void writeVarInt(DataOutputSerializer o, int v) throws IOException {
            while ((v & ~0x7F) != 0) {
                o.writeByte((v & 0x7F) | 0x80);
                v >>>= 7;
            }
            o.writeByte(v);
        }

        private static int readVarInt(DataInputDeserializer i) throws IOException {
            int v = 0, s = 0, b;
            do {
                b = i.readByte();
                v |= (b & 0x7F) << s;
                s += 7;
            } while ((b & 0x80) != 0);
            return v;
        }

        static void writeVarLong(DataOutputSerializer o, long v) throws IOException {
            long z = (v << 1) ^ (v >> 63);
            while ((z & ~0x7FL) != 0) {
                o.writeByte((int) ((z & 0x7F) | 0x80));
                z >>>= 7;
            }
            o.writeByte((int) z);
        }

        private static long readVarLong(DataInputDeserializer i) throws IOException {
            long z = 0;
            int s = 0, b;
            do {
                b = i.readByte();
                z |= (long) (b & 0x7F) << s;
                s += 7;
            } while ((b & 0x80) != 0);
            return (z >>> 1) ^ -(z & 1);
        }

        private Object[] decodeBid(byte[] x, int off, int len) throws IOException {
            in.setBuffer(x, off, len);
            long price = readVarLong(in);
            String cu = st.string(readVarLong(in));
            int z = cu.indexOf('\u0000');
            int h = readVarInt(in);
            int n = h >>> 1;
            byte[] u = new byte[n];
            if ((h & 1) == 0) {
                in.readFully(u);
            } else {
                int acc = 0, bits = 0;
                for (int i = 0; i < n; i++) {
                    if (bits < 6) {
                        acc = (acc << 8) | (in.readByte() & 0xFF);
                        bits += 8;
                    }
                    bits -= 6;
                    u[i] = (byte) (((acc >>> bits) & 0x3F) + 72);
                    acc &= (1 << bits) - 1;
                }
            }
            return new Object[] {price, StringData.fromString(cu.substring(0, z)),
                StringData.fromString(cu.substring(z + 1)), StringData.fromBytes(u)};
        }

        static void encodePerson(DataOutputSerializer buf, RowData p) throws IOException {
            writeStr(buf, p.getString(Plumbing.P_NAME));
            writeStr(buf, p.getString(Plumbing.P_EMAIL));
            writeStr(buf, p.getString(Plumbing.P_CREDIT_CARD));
            writeStr(buf, p.getString(Plumbing.P_CITY));
            writeStr(buf, p.getString(Plumbing.P_STATE));
            writeStr(buf, p.getString(Plumbing.P_EXTRA));
        }

        private Object[] decodePerson(byte[] x) throws IOException {
            in.setBuffer(x, 1, x.length - 1);
            return new Object[] {readStr(), readStr(), readStr(), readStr(), readStr(), readStr()};
        }

        static void encodeAuction(DataOutputSerializer buf, RowData a) throws IOException {
            writeStr(buf, a.getString(Plumbing.A_ITEM_NAME));
            writeStr(buf, a.getString(Plumbing.A_DESCRIPTION));
            writeVarLong(buf, a.getLong(Plumbing.A_INITIAL_BID));
            writeVarLong(buf, a.getLong(Plumbing.A_RESERVE));
            TimestampData dt = a.getTimestamp(Plumbing.A_DATE_TIME, 3);
            TimestampData ex = a.getTimestamp(Plumbing.A_EXPIRES, 3);
            writeVarLong(buf, dt.getMillisecond());
            writeVarInt(buf, dt.getNanoOfMillisecond());
            writeVarLong(buf, ex.getMillisecond());
            writeVarInt(buf, ex.getNanoOfMillisecond());
            writeVarLong(buf, a.getLong(Plumbing.A_CATEGORY));
            writeStr(buf, a.getString(Plumbing.A_EXTRA));
        }

        private Object[] decodeAuction(byte[] x) throws IOException {
            in.setBuffer(x, 1, x.length - 1);
            StringData item = readStr();
            StringData desc = readStr();
            long ib = readVarLong(in);
            long res = readVarLong(in);
            long dtm = readVarLong(in);
            int dtn = readVarInt(in);
            long exm = readVarLong(in);
            int exn = readVarInt(in);
            long cat = readVarLong(in);
            StringData extra = readStr();
            return new Object[] {item, desc, ib, res, TimestampData.fromEpochMillis(dtm, dtn),
                TimestampData.fromEpochMillis(exm, exn), cat, extra};
        }
    }
}
