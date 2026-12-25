// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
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
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;

/**
 * Nexmark q20: bids joined with their category-10 auction. A pre-filter chained to the source drops persons and
 * packs auctions (category 10: full row; others: id only) and bids into byte[] records; the join operator keeps,
 * per auction id on the heap (OwnedState): the packed auction row, or a "seen, not category 10" marker, or the bids
 * still waiting for their auction. Each pair is emitted once, when the later side arrives.
 */
public final class Q20Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "bid_dateTime", "bid_extra", "itemName",
            "description", "initialBid", "reserve", "auction_dateTime", "expires", "seller", "category", "auction_extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(),
            new TimestampType(3), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType(),
            new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType(),
            Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<byte[]> packed = Plumbing.events(env, a)
            .flatMap(new Pack())
            .returns(PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO)
            .name("pack");
        DataStream<RowData> rows = packed
            .keyBy(Q20Job::key, Types.LONG)
            .transform("join", InternalTypeInfo.of(OUT), new Join());

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    /** Big-endian accessors on packed records. */
    static final class Bits {
        long get(byte[] r, int o) {
            long v = 0;
            for (int i = 0; i < 8; i++) {
                v = (v << 8) | (r[o + i] & 0xFFL);
            }
            return v;
        }

        void set(byte[] r, int o, long v) {
            for (int i = 7; i >= 0; i--) {
                r[o + i] = (byte) v;
                v >>>= 8;
            }
        }
    }

    static final class IntBits {
        int get(byte[] r, int o) {
            return ((r[o] & 0xFF) << 24) | ((r[o + 1] & 0xFF) << 16) | ((r[o + 2] & 0xFF) << 8) | (r[o + 3] & 0xFF);
        }

        void set(byte[] r, int o, int v) {
            r[o] = (byte) (v >>> 24);
            r[o + 1] = (byte) (v >>> 16);
            r[o + 2] = (byte) (v >>> 8);
            r[o + 3] = (byte) v;
        }
    }

    static final Bits LONG = new Bits();
    static final IntBits INT = new IntBits();
    static final byte T_NON10 = 0, T_AUCTION = 1, T_BID = 2;

    static long key(byte[] r) {
        return LONG.get(r, 1);
    }

    /** Record layout: type, id/auction, then longs, then length-prefixed strings. */
    static final class Pack implements FlatMapFunction<RowData, byte[]> {
        private static final int MASK = 0;

        @Override
        public void flatMap(RowData e, Collector<byte[]> out) {
            int t = e.getInt(Plumbing.EVENT_TYPE);
            if (t == Plumbing.BID) {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                long au = b.getLong(Plumbing.B_AUCTION);
                byte[] ch = b.getString(Plumbing.B_CHANNEL).toBytes();
                byte[] url = b.getString(Plumbing.B_URL).toBytes();
                byte[] ex = b.getString(Plumbing.B_EXTRA).toBytes();
                byte[] r = new byte[1 + 32 + 12 + ch.length + url.length + ex.length];
                r[0] = T_BID;
                LONG.set(r, 1, b.getLong(Plumbing.B_AUCTION));
                LONG.set(r, 9, b.getLong(Plumbing.B_BIDDER));
                LONG.set(r, 17, b.getLong(Plumbing.B_PRICE));
                LONG.set(r, 25, b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond());
                int p = putStr(r, 33, ch);
                p = putStr(r, p, url);
                putStr(r, p, ex);
                out.collect(r);
            } else if (t == Plumbing.AUCTION) {
                RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                long id = a.getLong(Plumbing.A_ID);
                if (a.getLong(Plumbing.A_CATEGORY) != 10) {
                    byte[] r = new byte[17];
                    r[0] = T_NON10;
                    LONG.set(r, 1, id);
                    LONG.set(r, 9, a.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond());
                    out.collect(r);
                    return;
                }
                byte[] nm = a.getString(Plumbing.A_ITEM_NAME).toBytes();
                byte[] de = a.getString(Plumbing.A_DESCRIPTION).toBytes();
                byte[] ex = a.getString(Plumbing.A_EXTRA).toBytes();
                byte[] r = new byte[1 + 48 + 12 + nm.length + de.length + ex.length];
                r[0] = T_AUCTION;
                LONG.set(r, 1, id);
                LONG.set(r, 9, a.getLong(Plumbing.A_INITIAL_BID));
                LONG.set(r, 17, a.getLong(Plumbing.A_RESERVE));
                LONG.set(r, 25, a.getLong(Plumbing.A_SELLER));
                LONG.set(r, 33, a.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond());
                LONG.set(r, 41, a.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond());
                int p = putStr(r, 49, nm);
                p = putStr(r, p, de);
                putStr(r, p, ex);
                out.collect(r);
            }
        }

        private static int putStr(byte[] r, int p, byte[] s) {
            INT.set(r, p, s.length);
            System.arraycopy(s, 0, r, p + 4, s.length);
            return p + 4 + s.length;
        }
    }

    static StringData str(byte[] r, int p) {
        return StringData.fromBytes(r, p + 4, INT.get(r, p) );
    }

    static int next(byte[] r, int p) {
        return p + 4 + INT.get(r, p);
    }

    /** Bids waiting for their auction: [int length][packed bid]... */
    static final class Pending {
        byte[] buf = new byte[256];
        int len;

        void add(byte[] bid) {
            if (len + 4 + bid.length > buf.length) {
                buf = Arrays.copyOf(buf, Math.max(buf.length * 2, len + 4 + bid.length));
            }
            INT.set(buf, len, bid.length);
            System.arraycopy(bid, 0, buf, len + 4, bid.length);
            len += 4 + bid.length;
        }
    }

    static final Object NON10 = new Object();

    /** Open-addressing long -> Object map (no removals). */
    static final class LongMap {
        long[] keys = new long[16];
        Object[] vals = new Object[16];
        int size;

        Object get(long k) {
            int m = keys.length - 1;
            for (int i = hash(k) & m; ; i = (i + 1) & m) {
                Object v = vals[i];
                if (v == null) {
                    return null;
                }
                if (keys[i] == k) {
                    return v;
                }
            }
        }

        void put(long k, Object v) {
            if (size * 2 >= keys.length) {
                grow();
            }
            int m = keys.length - 1;
            for (int i = hash(k) & m; ; i = (i + 1) & m) {
                if (vals[i] == null) {
                    keys[i] = k;
                    vals[i] = v;
                    size++;
                    return;
                }
                if (keys[i] == k) {
                    vals[i] = v;
                    return;
                }
            }
        }

        private void grow() {
            long[] ok = keys;
            Object[] ov = vals;
            keys = new long[ok.length * 2];
            vals = new Object[ok.length * 2];
            size = 0;
            for (int i = 0; i < ok.length; i++) {
                if (ov[i] != null) {
                    put(ok[i], ov[i]);
                }
            }
        }

        static int hash(long k) {
            k *= 0x9E3779B97F4A7C15L;
            return (int) (k >>> 32);
        }
    }

    /** Open-addressing set of longs (no removals); -1 is the empty slot (ids are non-negative). */
    static final class LongSet {
        long[] keys = new long[16];
        int size;

        LongSet() {
            Arrays.fill(keys, -1L);
        }

        boolean contains(long k) {
            int m = keys.length - 1;
            for (int i = LongMap.hash(k) & m; ; i = (i + 1) & m) {
                long x = keys[i];
                if (x == k) {
                    return true;
                }
                if (x == -1L) {
                    return false;
                }
            }
        }

        void add(long k) {
            if (size * 2 >= keys.length) {
                long[] ok = keys;
                keys = new long[ok.length * 2];
                Arrays.fill(keys, -1L);
                size = 0;
                for (long x : ok) {
                    if (x != -1L) {
                        add(x);
                    }
                }
            }
            int m = keys.length - 1;
            for (int i = LongMap.hash(k) & m; ; i = (i + 1) & m) {
                if (keys[i] == k) {
                    return;
                }
                if (keys[i] == -1L) {
                    keys[i] = k;
                    size++;
                    return;
                }
            }
        }
    }

    static final class Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<byte[], RowData> {
        private transient LongMap[] maps;
        private transient LongSet[] non10s;
        private transient int start;
        private transient OwnedState st;
        private long wm = Long.MIN_VALUE;

        @Override
        public void processWatermark(org.apache.flink.streaming.api.watermark.Watermark mark) throws Exception {
            wm = mark.getTimestamp();
            super.processWatermark(mark);
        }
        private transient StreamRecord<RowData> reuse;

        @Override
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            KeyGroupRange range = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            start = range.getStartKeyGroup();
            maps = new LongMap[range.getNumberOfKeyGroups()];
            non10s = new LongSet[maps.length];
            for (int i = 0; i < maps.length; i++) {
                maps[i] = new LongMap();
                non10s[i] = new LongSet();
            }
            reuse = new StreamRecord<>(null);
            st = OwnedState.create(this, "join", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    Object v = maps[kg - start].get(id);
                    if (v == null) {
                        if (!non10s[kg - start].contains(id)) {
                            return false;
                        }
                        v = NON10;
                    }
                    if (v == NON10) {
                        out.writeByte(0);
                    } else if (v instanceof Pending p) {
                        out.writeByte(2);
                        out.writeInt(p.len);
                        out.write(p.buf, 0, p.len);
                    } else {
                        byte[] a = (byte[]) v;
                        out.writeByte(1);
                        out.writeInt(a.length);
                        out.write(a);
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    int tag = in.readByte();
                    Object v;
                    if (tag == 0) {
                        non10s[kg - start].add(id);
                        return;
                    } else if (tag == 2) {
                        Pending p = new Pending();
                        p.len = in.readInt();
                        p.buf = new byte[Math.max(p.len, 16)];
                        in.readFully(p.buf, 0, p.len);
                        v = p;
                    } else {
                        byte[] a = new byte[in.readInt()];
                        in.readFully(a);
                        v = a;
                    }
                    maps[kg - start].put(id, v);
                }
            });
        }

        @Override
        public void processElement(StreamRecord<byte[]> rec) {
            byte[] r = rec.getValue();
            long id = LONG.get(r, 1);
            long ts = r[0] == T_BID ? LONG.get(r, 25) : r[0] == T_AUCTION ? LONG.get(r, 33) : LONG.get(r, 9);
            if (ts <= wm) {
                throw new IllegalStateException("guard: bounded_disorder: record at " + ts
                    + " is at or behind the watermark " + wm);
            }
            int kg = st.currentKeyGroup() - start;
            LongMap m = maps[kg];
            LongSet n10 = non10s[kg];
            if (r[0] == T_BID) {
                if (n10.contains(id)) {
                    return;
                }
                Object v = m.get(id);
                if (v == null) {
                    Pending p = new Pending();
                    p.add(r);
                    m.put(id, p);
                    st.changed(0, id);
                } else if (v instanceof Pending p) {
                    p.add(r);
                    st.changed(0, id);
                } else {
                    emit(r, (byte[]) v);
                }
                return;
            }
            Object v = m.get(id);
            if ((v != null && !(v instanceof Pending)) || n10.contains(id)) {
                throw new IllegalStateException("guard: auction_unique: auction " + id + " arrived twice");
            }
            if (r[0] == T_NON10) {
                n10.add(id);
                if (v != null) {
                    m.put(id, NON10); // frees the pending bids
                }
            } else {
                m.put(id, r);
                if (v != null) {
                    Pending p = (Pending) v;
                    for (int o = 0; o < p.len; ) {
                        int n = INT.get(p.buf, o);
                        byte[] b = Arrays.copyOfRange(p.buf, o + 4, o + 4 + n);
                        emit(b, r);
                        o += 4 + n;
                    }
                }
            }
            st.changed(0, id);
        }

        private void emit(byte[] b, byte[] a) {
            int p = 33;
            StringData ch = str(b, p);
            p = next(b, p);
            StringData url = str(b, p);
            p = next(b, p);
            StringData bex = str(b, p);
            int q = 49;
            StringData nm = str(a, q);
            q = next(a, q);
            StringData de = str(a, q);
            q = next(a, q);
            StringData aex = str(a, q);
            RowData row = GenericRowData.of(
                LONG.get(b, 1), LONG.get(b, 9), LONG.get(b, 17), ch, url,
                TimestampData.fromEpochMillis(LONG.get(b, 25)), bex,
                nm, de, LONG.get(a, 9), LONG.get(a, 17),
                TimestampData.fromEpochMillis(LONG.get(a, 33)), TimestampData.fromEpochMillis(LONG.get(a, 41)),
                LONG.get(a, 25), 10L, aex);
            output.collect(reuse.replace(row));
        }

        @Override
        public void snapshotState(StateSnapshotContext context) throws Exception {
            super.snapshotState(context);
            st.snapshot();
        }
    }
}
