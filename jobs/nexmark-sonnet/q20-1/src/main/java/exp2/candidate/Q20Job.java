// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.runtime.state.StateInitializationContext;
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
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;

/**
 * Nexmark q20 as a bespoke job: a chained projection/pre-filter (persons dropped, category != 10 auctions reduced to an id)
 * and a keyed join on heap structures (open-addressing map id -> packed auction | closed marker | pending bids),
 * checkpointed through OwnedState. Bids of a known cat-10 auction are joined on arrival and never stored.
 */
public final class Q20Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "bid_dateTime", "bid_extra", "itemName",
            "description", "initialBid", "reserve", "auction_dateTime", "expires", "seller", "category", "auction_extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(),
            new TimestampType(3), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType(),
            new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType(),
            Plumbing.varchar()});

    /** Flat shuffle record: kind (0 bid, 1 cat-10 auction, 2 other auction), id, a1, a2, t1, t2, a3, s1, s2, s3. */
    static final RowType FLAT = Plumbing.row(
        new String[] {"kind", "id", "a1", "a2", "t1", "t2", "a3", "s1", "s2", "s3"},
        new LogicalType[] {new IntType(), new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3),
            new TimestampType(3), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<RowData> flat = Plumbing.events(env, a)
            .flatMap(new Project())
            .returns(InternalTypeInfo.of(FLAT))
            .name("project");

        DataStream<RowData> rows = flat
            .keyBy(r -> r.getLong(1))
            .transform("join", InternalTypeInfo.of(OUT), new Join());

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    /** Pre-filter and projection, chained to the source. */
    static final class Project extends RichFlatMapFunction<RowData, RowData> {
        private transient GenericRowData o;

        @Override
        public void open(OpenContext c) {
            o = new GenericRowData(10);
        }

        @Override
        public void flatMap(RowData e, Collector<RowData> out) {
            int t = e.getInt(Plumbing.EVENT_TYPE);
            if (t == Plumbing.BID) {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                long au = b.getLong(Plumbing.B_AUCTION);
                o.setField(0, 0);
                o.setField(1, au);
                o.setField(2, b.getLong(Plumbing.B_BIDDER));
                o.setField(3, b.getLong(Plumbing.B_PRICE));
                o.setField(4, b.getTimestamp(Plumbing.B_DATE_TIME, 3));
                o.setField(5, null);
                o.setField(6, null);
                o.setField(7, b.getString(Plumbing.B_CHANNEL));
                o.setField(8, b.getString(Plumbing.B_URL));
                o.setField(9, b.getString(Plumbing.B_EXTRA));
                out.collect(o);
            } else if (t == Plumbing.AUCTION) {
                RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                if (a.getLong(Plumbing.A_CATEGORY) == 10) {
                    o.setField(0, 1);
                    o.setField(1, a.getLong(Plumbing.A_ID));
                    o.setField(2, a.getLong(Plumbing.A_INITIAL_BID));
                    o.setField(3, a.getLong(Plumbing.A_RESERVE));
                    o.setField(4, a.getTimestamp(Plumbing.A_DATE_TIME, 3));
                    o.setField(5, a.getTimestamp(Plumbing.A_EXPIRES, 3));
                    o.setField(6, a.getLong(Plumbing.A_SELLER));
                    o.setField(7, a.getString(Plumbing.A_ITEM_NAME));
                    o.setField(8, a.getString(Plumbing.A_DESCRIPTION));
                    o.setField(9, a.getString(Plumbing.A_EXTRA));
                } else {
                    long id = a.getLong(Plumbing.A_ID);
                    o.setField(0, 2);
                    o.setField(1, id);
                    for (int i = 2; i < 10; i++) {
                        o.setField(i, null);
                    }
                    o.setField(2, a.getLong(Plumbing.A_CATEGORY));
                    o.setField(4, a.getTimestamp(Plumbing.A_DATE_TIME, 3));
                    o.setField(6, a.getLong(Plumbing.A_SELLER));
                }
                out.collect(o);
            }
        }
    }

    static final class Pend {
        byte[][] a = new byte[2][];
        int n;

        void add(byte[] b) {
            if (n == a.length) {
                a = java.util.Arrays.copyOf(a, n * 2);
            }
            a[n++] = b;
        }
    }

    static final int CHUNK_BITS = 20, CHUNK = 1 << CHUNK_BITS;

    /** Keyed join. */
    static final class Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData> {
        private transient long[] keys;
        /** 0 empty, 1 closed marker, 2 pending (in pend), else (arena offset << 2) | 3. */
        private transient long[] vals;
        private transient java.util.HashMap<Long, Pend> pend;
        private transient byte[][] chunks;
        private transient int nChunks, chunkPos;
        private transient int size, mask;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            keys = new long[1 << 16];
            vals = new long[1 << 16];
            pend = new java.util.HashMap<>();
            chunks = new byte[64][];
            nChunks = 0;
            chunkPos = CHUNK;
            mask = keys.length - 1;
            size = 0;
            st = OwnedState.create(this, "join", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    long v = get(id);
                    if (v == 0) {
                        return false;
                    }
                    if (v == 1) {
                        out.writeByte(2);
                    } else if (v == 2) {
                        Pend p = pend.get(id);
                        out.writeByte(3);
                        out.writeInt(p.n);
                        for (int i = 0; i < p.n; i++) {
                            out.writeInt(p.a[i].length);
                            out.write(p.a[i]);
                        }
                    } else {
                        long off = v >>> 2;
                        byte[] c = chunks[(int) (off >>> CHUNK_BITS)];
                        int pos = (int) (off & (CHUNK - 1));
                        int len = ByteBuffer.wrap(c).getInt(pos);
                        out.writeByte(1);
                        out.writeInt(len);
                        out.write(c, pos + 4, len);
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    int tag = in.readByte();
                    if (tag == 2) {
                        put(id, 1);
                    } else if (tag == 1) {
                        put(id, store(readBytes(in)));
                    } else {
                        Pend p = new Pend();
                        int n = in.readInt();
                        for (int i = 0; i < n; i++) {
                            p.add(readBytes(in));
                        }
                        pend.put(id, p);
                        put(id, 2);
                    }
                }
            });
        }

        private static byte[] readBytes(DataInputView in) throws IOException {
            byte[] b = new byte[in.readInt()];
            in.readFully(b);
            return b;
        }

        private long store(byte[] a) {
            int need = a.length + 4;
            if (chunkPos + need > CHUNK || nChunks == 0) {
                if (nChunks == chunks.length) {
                    chunks = java.util.Arrays.copyOf(chunks, nChunks * 2);
                }
                chunks[nChunks++] = new byte[Math.max(CHUNK, need)];
                chunkPos = 0;
            }
            byte[] c = chunks[nChunks - 1];
            ByteBuffer.wrap(c).putInt(chunkPos, a.length);
            System.arraycopy(a, 0, c, chunkPos + 4, a.length);
            long off = ((long) (nChunks - 1) << CHUNK_BITS) | chunkPos;
            chunkPos += need;
            return (off << 2) | 3;
        }

        private long get(long id) {
            int i = hash(id) & mask;
            long v;
            while ((v = vals[i]) != 0) {
                if (keys[i] == id) {
                    return v;
                }
                i = (i + 1) & mask;
            }
            return 0;
        }

        private void put(long id, long v) {
            int i = hash(id) & mask;
            while (vals[i] != 0) {
                if (keys[i] == id) {
                    vals[i] = v;
                    return;
                }
                i = (i + 1) & mask;
            }
            keys[i] = id;
            vals[i] = v;
            if (++size * 2 > keys.length) {
                long[] ok = keys;
                long[] ov = vals;
                keys = new long[ok.length * 2];
                vals = new long[ok.length * 2];
                mask = keys.length - 1;
                for (int j = 0; j < ok.length; j++) {
                    if (ov[j] != 0) {
                        int k = hash(ok[j]) & mask;
                        while (vals[k] != 0) {
                            k = (k + 1) & mask;
                        }
                        keys[k] = ok[j];
                        vals[k] = ov[j];
                    }
                }
            }
        }

        private static int hash(long x) {
            x *= 0x9E3779B97F4A7C15L;
            return (int) (x >>> 32);
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) throws Exception {
            RowData r = rec.getValue();
            int kind = r.getInt(0);
            long id = r.getLong(1);
            long v = get(id);
            if (kind == 0) {
                if (v == 1) {
                    return;
                }
                if (v >= 3) {
                    long off = v >>> 2;
                    emit(r, chunks[(int) (off >>> CHUNK_BITS)], (int) (off & (CHUNK - 1)) + 4);
                    return;
                }
                Pend p;
                if (v == 0) {
                    p = new Pend();
                    pend.put(id, p);
                    put(id, 2);
                } else {
                    p = pend.get(id);
                }
                p.add(packBid(r));
                st.changed(0, id);
                return;
            }
            if (kind == 2 && (v == 1 || v >= 3)) {
                // a second non-category-10 record of a known id cannot change the join (only category-10 auctions join)
                return;
            }
            if (v == 1 || v >= 3) {
                throw new IllegalStateException("guard: auction_unique: auction id " + id + " seen twice: " + describe(r));
            }
            if (kind == 2) {
                put(id, 1);
                st.changed(0, id);
                return;
            }
            byte[] a = packAuction(r);
            long ref = store(a);
            put(id, ref);
            st.changed(0, id);
            if (v == 2) {
                Pend p = pend.remove(id);
                for (int i = 0; i < p.n; i++) {
                    emitPacked(id, p.a[i], a, 0);
                }
            }
        }

        private static String describe(RowData r) {
            return "{\"id\":" + r.getLong(1) + ",\"dateTime\":\"" + r.getTimestamp(4, 3).toString().replace('T', ' ')
                + "\",\"seller\":" + r.getLong(6) + ",\"category\":" + (r.getInt(0) == 1 ? 10L : r.getLong(2)) + "}";
        }

        private static byte[] bytes(RowData r, int i) {
            return r.isNullAt(i) ? null : r.getString(i).toBytes();
        }

        private static byte[] pack(long x, long y, long z, long w, long u, byte[] s1, byte[] s2, byte[] s3, int fixed) {
            int l1 = s1 == null ? 0 : s1.length, l2 = s2 == null ? 0 : s2.length, l3 = s3 == null ? 0 : s3.length;
            ByteBuffer bb = ByteBuffer.allocate(fixed * 8 + 12 + l1 + l2 + l3);
            bb.putLong(x).putLong(y).putLong(z);
            if (fixed == 5) {
                bb.putLong(w).putLong(u);
            }
            bb.putInt(s1 == null ? -1 : l1).putInt(s2 == null ? -1 : l2).putInt(s3 == null ? -1 : l3);
            if (s1 != null) {
                bb.put(s1);
            }
            if (s2 != null) {
                bb.put(s2);
            }
            if (s3 != null) {
                bb.put(s3);
            }
            return bb.array();
        }

        private static byte[] packBid(RowData r) {
            return pack(r.getLong(2), r.getLong(3), r.getTimestamp(4, 3).getMillisecond(), 0, 0,
                bytes(r, 7), bytes(r, 8), bytes(r, 9), 3);
        }

        private static byte[] packAuction(RowData r) {
            return pack(r.getLong(2), r.getLong(3), r.getTimestamp(4, 3).getMillisecond(),
                r.getTimestamp(5, 3).getMillisecond(), r.getLong(6), bytes(r, 7), bytes(r, 8), bytes(r, 9), 5);
        }

        private static StringData str(byte[] b, int off, int len) {
            return len < 0 ? null : BinaryStringData.fromBytes(b, off, len);
        }

        private void emit(RowData r, byte[] a, int base) {
            ByteBuffer ab = ByteBuffer.wrap(a);
            GenericRowData o = new GenericRowData(16);
            o.setField(0, r.getLong(1));
            o.setField(1, r.getLong(2));
            o.setField(2, r.getLong(3));
            o.setField(3, r.getString(7));
            o.setField(4, r.getString(8));
            o.setField(5, r.getTimestamp(4, 3));
            o.setField(6, r.getString(9));
            fillAuction(o, ab, a, base);
            output.collect(new StreamRecord<>(o));
        }

        private void emitPacked(long id, byte[] b, byte[] a, int base) {
            ByteBuffer bb = ByteBuffer.wrap(b);
            GenericRowData o = new GenericRowData(16);
            o.setField(0, id);
            o.setField(1, bb.getLong(0));
            o.setField(2, bb.getLong(8));
            o.setField(5, TimestampData.fromEpochMillis(bb.getLong(16)));
            int l1 = bb.getInt(24), l2 = bb.getInt(28), l3 = bb.getInt(32);
            int off = 36;
            o.setField(3, str(b, off, l1));
            off += Math.max(l1, 0);
            o.setField(4, str(b, off, l2));
            off += Math.max(l2, 0);
            o.setField(6, str(b, off, l3));
            fillAuction(o, ByteBuffer.wrap(a), a, base);
            output.collect(new StreamRecord<>(o));
        }

        private static void fillAuction(GenericRowData o, ByteBuffer ab, byte[] a, int base) {
            o.setField(9, ab.getLong(base));
            o.setField(10, ab.getLong(base + 8));
            o.setField(11, TimestampData.fromEpochMillis(ab.getLong(base + 16)));
            o.setField(12, TimestampData.fromEpochMillis(ab.getLong(base + 24)));
            o.setField(13, ab.getLong(base + 32));
            o.setField(14, 10L);
            int l1 = ab.getInt(base + 40), l2 = ab.getInt(base + 44), l3 = ab.getInt(base + 48);
            int off = base + 52;
            o.setField(7, str(a, off, l1));
            off += Math.max(l1, 0);
            o.setField(8, str(a, off, l2));
            off += Math.max(l2, 0);
            o.setField(15, str(a, off, l3));
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }
}
