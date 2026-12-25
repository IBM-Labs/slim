// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q20 (bids joined with their auction, for auctions in category 10), see q20.sql.
 *
 * <p>Stage-3 summary per auction id: the key's one category-10 auction (8 projected columns) and the bids that
 * arrived before it. Ablation rung r2 (results/ladder/BRIEF.md): all state in Flink-managed keyed state of the
 * auction id, read and written per record: the auction row in {@code ValueState}, the early bids in {@code ListState}
 * (cleared when the auction arrives), and the "seen auction" entry with its category-10 bit in {@code ValueState}. The
 * seen entry is the {@code auction_unique} guard (a second auction of an id stops the job) and lets bids of
 * non-category-10 auctions be dropped.
 *
 * <p>A pre-filter chained to the source drops persons and strips non-category-10 auctions to their id.
 */
public final class Q20Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "bid_dateTime", "bid_extra", "itemName",
            "description", "initialBid", "reserve", "auction_dateTime", "expires", "seller", "category", "auction_extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(),
            new TimestampType(3), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType(),
            new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType(),
            Plumbing.varchar()});

    /**
     * Flat projected record sent through the shuffle. Bid (T=2): id=auction, a=bidder, b=price, s1=channel, s2=url,
     * s3=extra, t1=dateTime. Category-10 auction (T=1): id, a=initialBid, b=reserve, c=seller, s1=itemName,
     * s2=description, s3=extra, t1=dateTime, t2=expires. Other auction (T=3): id only.
     */
    static final int T = 0, ID = 1, LA = 2, LB = 3, LC = 4, S1 = 5, S2 = 6, S3 = 7, T1 = 8, T2 = 9;
    static final int OTHER_AUCTION = 3;
    static final RowType FLAT = Plumbing.row(
        new String[] {"t", "id", "a", "b", "c", "s1", "s2", "s3", "t1", "t2"},
        new LogicalType[] {new org.apache.flink.table.types.logical.IntType(), new BigIntType(), new BigIntType(),
            new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(),
            new TimestampType(3), new TimestampType(3)});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<byte[]> pre = Plumbing.events(env, a)
            .process(new PreFilter())
            .returns(org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO)
            .name("auctions-and-bids");
        DataStream<RowData> rows = pre
            .keyBy(new KeySelector<byte[], Long>() {
                @Override
                public Long getKey(byte[] r) {
                    return Enc.id(r);
                }
            })
            .transform("join", InternalTypeInfo.of(OUT), new Join());

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    /**
     * Drops persons; projects bids and category-10 auctions to FLAT, other auctions to their id. Stateless: every
     * auction reaches the auction_unique guard of the join before any state acts on it.
     */
    static final class PreFilter extends ProcessFunction<RowData, byte[]> {
        private transient GenericRowData o;
        private final Enc enc = new Enc();

        @Override
        public void processElement(RowData e, Context ctx, Collector<byte[]> out) {
            int t = e.getInt(Plumbing.EVENT_TYPE);
            if (o == null) {
                o = new GenericRowData(10);
            }
            if (t == Plumbing.BID) {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                o.setField(T, Plumbing.BID);
                o.setField(ID, b.getLong(Plumbing.B_AUCTION));
                o.setField(LA, b.getLong(Plumbing.B_BIDDER));
                o.setField(LB, b.getLong(Plumbing.B_PRICE));
                o.setField(LC, null);
                o.setField(S1, b.getString(Plumbing.B_CHANNEL));
                o.setField(S2, b.getString(Plumbing.B_URL));
                o.setField(S3, b.getString(Plumbing.B_EXTRA));
                o.setField(T1, b.getTimestamp(Plumbing.B_DATE_TIME, 3));
                o.setField(T2, null);
                out.collect(enc.encode(o));
            } else if (t == Plumbing.AUCTION) {
                RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                o.setField(ID, a.getLong(Plumbing.A_ID));
                if (a.getLong(Plumbing.A_CATEGORY) == 10) {
                    o.setField(T, Plumbing.AUCTION);
                    o.setField(LA, a.getLong(Plumbing.A_INITIAL_BID));
                    o.setField(LB, a.getLong(Plumbing.A_RESERVE));
                    o.setField(LC, a.getLong(Plumbing.A_SELLER));
                    o.setField(S1, a.getString(Plumbing.A_ITEM_NAME));
                    o.setField(S2, a.getString(Plumbing.A_DESCRIPTION));
                    o.setField(S3, a.getString(Plumbing.A_EXTRA));
                    o.setField(T1, a.getTimestamp(Plumbing.A_DATE_TIME, 3));
                    o.setField(T2, a.getTimestamp(Plumbing.A_EXPIRES, 3));
                } else {
                    o.setField(T, OTHER_AUCTION);
                    for (int i = LA; i <= T2; i++) {
                        o.setField(i, null);
                    }
                }
                out.collect(enc.encode(o));
            }
        }
    }

    /** Compact byte encoding of a FLAT record for the shuffle (cheaper than RowData's serializer). */
    static final class Enc implements java.io.Serializable {
        private transient byte[] buf;
        private transient int n;

        static long id(byte[] r) {
            long v = 0;
            for (int i = 1; i <= 8; i++) {
                v = (v << 8) | (r[i] & 0xFF);
            }
            return v;
        }

        byte[] encode(RowData o) {
            if (buf == null) {
                buf = new byte[1024];
            }
            n = 0;
            int t = o.getInt(T);
            ensure(9);
            buf[n++] = (byte) t;
            putLong(o.getLong(ID));
            if (t == Plumbing.BID) {
                putLong(o.getLong(LA));
                putLong(o.getLong(LB));
                putTs(o.getTimestamp(T1, 3));
                putStr(o.getString(S1));
                putStr(o.getString(S2));
                putStr(o.getString(S3));
            } else if (t == Plumbing.AUCTION) {
                putLong(o.getLong(LA));
                putLong(o.getLong(LB));
                putLong(o.getLong(LC));
                putTs(o.getTimestamp(T1, 3));
                putTs(o.getTimestamp(T2, 3));
                putStr(o.getString(S1));
                putStr(o.getString(S2));
                putStr(o.getString(S3));
            }
            return java.util.Arrays.copyOf(buf, n);
        }

        private void ensure(int k) {
            if (n + k > buf.length) {
                buf = java.util.Arrays.copyOf(buf, Math.max(buf.length * 2, n + k));
            }
        }

        private void putLong(long v) {
            ensure(8);
            for (int i = 56; i >= 0; i -= 8) {
                buf[n++] = (byte) (v >>> i);
            }
        }

        private void putInt(int v) {
            ensure(4);
            for (int i = 24; i >= 0; i -= 8) {
                buf[n++] = (byte) (v >>> i);
            }
        }

        private void putTs(org.apache.flink.table.data.TimestampData ts) {
            putLong(ts.getMillisecond());
            putInt(ts.getNanoOfMillisecond());
        }

        private void putStr(org.apache.flink.table.data.StringData s) {
            if (s == null) {
                putInt(-1);
                return;
            }
            byte[] b = s.toBytes();
            putInt(b.length);
            ensure(b.length);
            System.arraycopy(b, 0, buf, n, b.length);
            n += b.length;
        }

        /** Decoder position (decode is single-threaded per operator; a fresh row per record). */
        private static final class In {
            final byte[] r;
            int p;

            In(byte[] r) {
                this.r = r;
            }

            long l() {
                long v = 0;
                for (int i = 0; i < 8; i++) {
                    v = (v << 8) | (r[p++] & 0xFF);
                }
                return v;
            }

            int i() {
                int v = 0;
                for (int k = 0; k < 4; k++) {
                    v = (v << 8) | (r[p++] & 0xFF);
                }
                return v;
            }

            org.apache.flink.table.data.TimestampData ts() {
                long m = l();
                return org.apache.flink.table.data.TimestampData.fromEpochMillis(m, i());
            }

            org.apache.flink.table.data.StringData s() {
                int len = i();
                if (len < 0) {
                    return null;
                }
                org.apache.flink.table.data.StringData v =
                    org.apache.flink.table.data.binary.BinaryStringData.fromBytes(r, p, len);
                p += len;
                return v;
            }
        }

        static GenericRowData decode(byte[] r) {
            GenericRowData o = new GenericRowData(10);
            In in = new In(r);
            int t = r[0];
            in.p = 1;
            o.setField(T, t);
            o.setField(ID, in.l());
            if (t == Plumbing.BID) {
                o.setField(LA, in.l());
                o.setField(LB, in.l());
                o.setField(T1, in.ts());
                o.setField(S1, in.s());
                o.setField(S2, in.s());
                o.setField(S3, in.s());
            } else if (t == Plumbing.AUCTION) {
                o.setField(LA, in.l());
                o.setField(LB, in.l());
                o.setField(LC, in.l());
                o.setField(T1, in.ts());
                o.setField(T2, in.ts());
                o.setField(S1, in.s());
                o.setField(S2, in.s());
                o.setField(S3, in.s());
            }
            return o;
        }
    }

    /** Keyed by auction id. */
    static final class Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<byte[], RowData> {
        private transient ValueState<RowData> auction;
        /** Bids that arrived before their auction (cleared when it arrives). */
        private transient ListState<RowData> early;
        /** Seen-auction entry of the key: seen << 1 | cat10; 0: bids buffered, auction not yet seen; null: neither. */
        private transient ValueState<Integer> seen;

        @Override
        public void open() throws Exception {
            super.open();
            auction = getRuntimeContext().getState(new ValueStateDescriptor<>("auction", InternalTypeInfo.of(FLAT)));
            early = getRuntimeContext().getListState(new ListStateDescriptor<>("early", InternalTypeInfo.of(FLAT)));
            seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Types.INT));
        }

        @Override
        public void processElement(StreamRecord<byte[]> record) throws Exception {
            RowData e = Enc.decode(record.getValue());
            long id = e.getLong(ID);
            int t = e.getInt(T);
            if (t == Plumbing.BID) {
                Integer v = seen.value();
                if (v != null) {
                    if ((v & 2) == 0) {
                        addEarly(id, e);
                    } else if ((v & 1) != 0) {
                        RowData a = auction.value();
                        output.collect(new StreamRecord<>(join(e, id, a)));
                    }
                } else {
                    seen.update(0);
                    addEarly(id, e);
                }
            } else {
                boolean cat10 = t == Plumbing.AUCTION;
                Integer old = seen.value();
                int v = 2 | (cat10 ? 1 : 0);
                boolean pending = false;
                if (old != null) {
                    if ((old & 2) != 0) {
                        throw new IllegalStateException("guard: auction_unique: auction id " + id + " seen twice");
                    }
                    pending = true;
                }
                seen.update(v);
                if (cat10) {
                    RowData a = project(e);
                    auction.update(a);
                    if (pending) {
                        for (RowData b : early.get()) {
                            output.collect(new StreamRecord<>(join(b, id, a)));
                        }
                    }
                }
                if (pending) {
                    early.clear();
                }
            }
        }

        private void addEarly(long id, RowData e) throws Exception {
            GenericRowData b = new GenericRowData(10);
            b.setField(T, Plumbing.BID);
            b.setField(ID, id);
            b.setField(LA, e.getLong(LA));
            b.setField(LB, e.getLong(LB));
            b.setField(S1, Rows.copyString(e.getString(S1)));
            b.setField(S2, Rows.copyString(e.getString(S2)));
            b.setField(S3, Rows.copyString(e.getString(S3)));
            b.setField(T1, e.getTimestamp(T1, 3));
            early.add(b);
        }

        /** Detached copy of a category-10 auction record. */
        private static RowData project(RowData a) {
            GenericRowData r = new GenericRowData(10);
            r.setField(T, Plumbing.AUCTION);
            r.setField(ID, a.getLong(ID));
            r.setField(LA, a.getLong(LA));
            r.setField(LB, a.getLong(LB));
            r.setField(LC, a.getLong(LC));
            r.setField(S1, Rows.copyString(a.getString(S1)));
            r.setField(S2, Rows.copyString(a.getString(S2)));
            r.setField(S3, Rows.copyString(a.getString(S3)));
            r.setField(T1, a.getTimestamp(T1, 3));
            r.setField(T2, a.getTimestamp(T2, 3));
            return r;
        }

        private static RowData join(RowData b, long id, RowData a) {
            return GenericRowData.of(
                id, b.getLong(LA), b.getLong(LB), b.getString(S1), b.getString(S2), b.getTimestamp(T1, 3),
                b.getString(S3),
                a.getString(S1), a.getString(S2), a.getLong(LA), a.getLong(LB), a.getTimestamp(T1, 3),
                a.getTimestamp(T2, 3), a.getLong(LC), 10L, a.getString(S3));
        }
    }
}
