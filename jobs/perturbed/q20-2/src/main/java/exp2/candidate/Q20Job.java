// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.OutputTag;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.util.Map;

/**
 * Nexmark q20 (bids joined with their auction, for auctions in category 10), see q20.sql.
 *
 * <p>A pre-filter chained to the source drops persons and projects bids and auctions to a flat row (MID); a
 * non-category-10 auction becomes a dead marker (id only). The join, keyed by auction id, keeps on the heap
 * (checkpointed through {@link OwnedState}): the category-10 auction rows (part 0), pages of dead ids (part 1) and the
 * bids still waiting for their auction (part 2). Under {@code unique_auction} (guarded: a second auction with a known
 * id stops the job) a bid after its auction is emitted or dropped at once and never stored.
 */
public final class Q20Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "bid_dateTime", "bid_extra", "itemName",
            "description", "initialBid", "reserve", "auction_dateTime", "expires", "seller", "category", "auction_extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(),
            new TimestampType(3), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType(),
            new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType(),
            Plumbing.varchar()});

    /** Kinds of MID rows. */
    static final int K_A10 = 1, K_BID = 2, K_DEAD = 3;

    /**
     * kind, id; bid: bidder, price, dateTime, -, -, channel, url, extra; auction: initialBid, reserve, dateTime,
     * expires, seller, itemName, description, extra.
     */
    static final RowType MID = Plumbing.row(
        new String[] {"kind", "id", "l1", "l2", "l3", "l4", "l5", "s1", "s2", "s3"},
        new LogicalType[] {new IntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(),
            new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar()});

    static final OutputTag<RowData> TO_JOIN = new OutputTag<>("to-join", InternalTypeInfo.of(MID));

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        SingleOutputStreamOperator<RowData> local = Plumbing.events(env, a)
            .transform("project", InternalTypeInfo.of(OUT), new Project());
        DataStream<RowData> joined = local.getSideOutput(TO_JOIN)
            .keyBy(r -> r.getLong(1))
            .transform("join", InternalTypeInfo.of(OUT), new Join());

        Plumbing.sink(joined, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    static long millis(RowData r, int i) {
        return r.getTimestamp(i, 3).getMillisecond();
    }

    /**
     * Drops persons; projects bids and auctions; non-10 auctions become dead markers. Stateless: every bid and every
     * auction goes to the join (side output), so nothing upstream of the unique_auction guard acts on a record the
     * guard may still reject.
     */
    static final class Project extends AbstractStreamOperator<RowData>
            implements OneInputStreamOperator<RowData, RowData> {
        /** Reused rows: the side output serializes a row before the next one is built. */
        private transient BinaryRowData bidRow;
        private transient BinaryRowWriter bidW;
        private transient GenericRowData aucRow;
        private transient StreamRecord<RowData> sideRec;

        private static void str(BinaryRowWriter w, int i, RowData r, int f) {
            if (r.isNullAt(f)) w.setNullAt(i);
            else w.writeString(i, r.getString(f));
        }

        @Override
        public void open() throws Exception {
            super.open();
            sideRec = new StreamRecord<>(null);
            bidRow = new BinaryRowData(10);
            bidW = new BinaryRowWriter(bidRow, 256);
            aucRow = new GenericRowData(10);
        }

        private void toJoin(RowData r) {
            output.collect(TO_JOIN, sideRec.replace(r));
        }

        private void sendBid(RowData b, long aid) {
            BinaryRowWriter w = bidW;
            w.reset();
            w.writeInt(0, K_BID);
            w.writeLong(1, aid);
            w.writeLong(2, b.getLong(Plumbing.B_BIDDER));
            w.writeLong(3, b.getLong(Plumbing.B_PRICE));
            w.writeLong(4, millis(b, Plumbing.B_DATE_TIME));
            w.writeLong(5, 0L);
            w.writeLong(6, 0L);
            str(w, 7, b, Plumbing.B_CHANNEL);
            str(w, 8, b, Plumbing.B_URL);
            str(w, 9, b, Plumbing.B_EXTRA);
            w.complete();
            toJoin(bidRow);
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) {
            RowData e = rec.getValue();
            int t = e.getInt(Plumbing.EVENT_TYPE);
            if (t == Plumbing.BID) {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                sendBid(b, b.getLong(Plumbing.B_AUCTION));
            } else if (t == Plumbing.AUCTION) {
                RowData x = e.getRow(Plumbing.AUCTION_ROW, 10);
                GenericRowData m = aucRow;
                m.setField(1, x.getLong(Plumbing.A_ID));
                if (x.getLong(Plumbing.A_CATEGORY) == 10) {
                    m.setField(0, K_A10);
                    m.setField(2, x.getLong(Plumbing.A_INITIAL_BID));
                    m.setField(3, x.getLong(Plumbing.A_RESERVE));
                    m.setField(4, millis(x, Plumbing.A_DATE_TIME));
                    m.setField(5, millis(x, Plumbing.A_EXPIRES));
                    m.setField(6, x.getLong(Plumbing.A_SELLER));
                    m.setField(7, x.getString(Plumbing.A_ITEM_NAME));
                    m.setField(8, x.getString(Plumbing.A_DESCRIPTION));
                    m.setField(9, x.getString(Plumbing.A_EXTRA));
                } else {
                    m.setField(0, K_DEAD);
                    m.setField(2, 0L);
                    m.setField(3, 0L);
                    m.setField(4, 0L);
                    m.setField(5, 0L);
                    m.setField(6, 0L);
                    m.setField(7, null);
                    m.setField(8, null);
                    m.setField(9, null);
                }
                toJoin(m);
            }
        }
    }

    /** Append-only byte buffer: 8-byte longs and length-prefixed (-1: null) UTF-8 strings. */
    static final class Buf {
        byte[] b;
        int n;

        Buf(int cap) {
            b = new byte[cap];
        }

        private void ensure(int k) {
            if (n + k > b.length) b = java.util.Arrays.copyOf(b, Math.max(b.length * 2, n + k));
        }

        void putLong(long v) {
            ensure(8);
            setLong(b, n, v);
            n += 8;
        }

        void putStr(RowData r, int i) {
            if (r.isNullAt(i)) {
                ensure(4);
                setInt(b, n, -1);
                n += 4;
                return;
            }
            byte[] s = r.getString(i).toBytes();
            ensure(4 + s.length);
            setInt(b, n, s.length);
            System.arraycopy(s, 0, b, n + 4, s.length);
            n += 4 + s.length;
        }

        byte[] trimmed() {
            return n == b.length ? b : java.util.Arrays.copyOf(b, n);
        }
    }

    static void setLong(byte[] b, int off, long v) {
        for (int i = 7; i >= 0; i--) {
            b[off + i] = (byte) v;
            v >>>= 8;
        }
    }

    static void setInt(byte[] b, int off, int v) {
        b[off] = (byte) (v >>> 24);
        b[off + 1] = (byte) (v >>> 16);
        b[off + 2] = (byte) (v >>> 8);
        b[off + 3] = (byte) v;
    }

    static int getInt(byte[] b, int off) {
        return (b[off] << 24) | ((b[off + 1] & 0xff) << 16) | ((b[off + 2] & 0xff) << 8) | (b[off + 3] & 0xff);
    }

    static long getLong(byte[] b, int off) {
        long v = 0;
        for (int i = 0; i < 8; i++) v = (v << 8) | (b[off + i] & 0xff);
        return v;
    }

    /** Length-prefixed string at off (zero-copy view), null for -1. */
    static StringData getStr(byte[] b, int off) {
        int len = getInt(b, off);
        return len < 0 ? null : org.apache.flink.table.data.binary.BinaryStringData.fromBytes(b, off + 4, len);
    }

    static int skipStr(byte[] b, int off) {
        int len = getInt(b, off);
        return off + 4 + Math.max(len, 0);
    }

    static byte[] bytes(RowData r, int i) {
        return r.isNullAt(i) ? null : r.getString(i).toBytes();
    }

    static StringData str(byte[] b) {
        return b == null ? null : StringData.fromBytes(b);
    }

    static void writeBytes(DataOutputView out, byte[] b) throws IOException {
        if (b == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(b.length);
            out.write(b);
        }
    }

    static byte[] readBytes(DataInputView in) throws IOException {
        int n = in.readInt();
        if (n < 0) return null;
        byte[] b = new byte[n];
        in.readFully(b);
        return b;
    }

    /** Keyed by auction id. */
    static final class Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData> {
        private static final long P_AUCTION = 0, P_DEAD = 1, P_PENDING = 2;

        /** Per key group: auction id -> packed row (initialBid, reserve, dateTime, expires, seller, itemName, description, extra). */
        private transient LongMap<byte[]>[] auctions;
        /** Per key group: ids of non-10 auctions (dead markers; also the unique_auction guard set). */
        private transient LongSet[] dead;
        /** Per key group: auction id -> packed waiting bids (bidder, price, dateTime, channel, url, extra)*. */
        private transient LongMap<Buf>[] pending;
        private transient OwnedState st;
        private transient int start;
        /** Reused output row: the sink (chained or across the network) consumes it inside collect. */
        private transient GenericRowData outRow;
        private transient StreamRecord<RowData> outRec;

        @Override
        @SuppressWarnings("unchecked")
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            org.apache.flink.runtime.state.KeyGroupRange r = org.apache.flink.runtime.state.KeyGroupRangeAssignment
                .computeKeyGroupRangeForOperatorIndex(Plumbing.MAX_PARALLELISM,
                    getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            start = r.getStartKeyGroup();
            outRow = new GenericRowData(16);
            outRec = new StreamRecord<>(null);
            int n = r.getNumberOfKeyGroups();
            auctions = new LongMap[n];
            dead = new LongSet[n];
            pending = new LongMap[n];
            for (int i = 0; i < n; i++) {
                auctions[i] = new LongMap<>(1024);
                dead[i] = new LongSet(1024);
                pending[i] = new LongMap<>(1024);
            }
            st = OwnedState.create(this, "q20", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    int g = kg - start;
                    if (part == P_AUCTION) {
                        byte[] a = auctions[g].get(id);
                        if (a == null) return false;
                        out.writeInt(a.length);
                        out.write(a);
                        return true;
                    } else if (part == P_DEAD) {
                        return dead[g].contains(id);
                    } else {
                        Buf p = pending[g].get(id);
                        if (p == null) return false;
                        out.writeInt(p.n);
                        out.write(p.b, 0, p.n);
                        return true;
                    }
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    int g = kg - start;
                    if (part == P_AUCTION) {
                        byte[] a = new byte[in.readInt()];
                        in.readFully(a);
                        auctions[g].put(id, a);
                    } else if (part == P_DEAD) {
                        dead[g].add(id);
                    } else {
                        Buf p = new Buf(in.readInt());
                        in.readFully(p.b);
                        p.n = p.b.length;
                        pending[g].put(id, p);
                    }
                }
            });
        }

        private boolean isDead(int g, long id) {
            return dead[g].contains(id);
        }

        private void addDead(int g, long id) {
            dead[g].add(id);
            st.changed(P_DEAD, id);
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) throws Exception {
            RowData m = rec.getValue();
            int kind = m.getInt(0);
            long id = m.getLong(1);
            int g = st.currentKeyGroup() - start;
            if (kind == K_BID) {
                byte[] a = auctions[g].get(id);
                if (a != null) {
                    emit(id, m.getLong(2), m.getLong(3), m.getLong(4), m.isNullAt(7) ? null : m.getString(7),
                        m.isNullAt(8) ? null : m.getString(8), m.isNullAt(9) ? null : m.getString(9), a);
                } else if (!isDead(g, id)) {
                    Buf p = pending[g].get(id);
                    if (p == null) {
                        p = new Buf(128);
                        pending[g].put(id, p);
                    }
                    p.putLong(m.getLong(2));
                    p.putLong(m.getLong(3));
                    p.putLong(m.getLong(4));
                    p.putStr(m, 7);
                    p.putStr(m, 8);
                    p.putStr(m, 9);
                    st.changed(P_PENDING, id);
                }
                return;
            }
            if (auctions[g].get(id) != null || isDead(g, id)) {
                throw new IllegalStateException("guard: unique_auction: auction id " + id + " seen twice");
            }
            Buf p = pending[g].get(id);
            if (kind == K_A10) {
                Buf r = new Buf(64 + 8 * 5);
                for (int i = 2; i <= 6; i++) r.putLong(m.getLong(i));
                r.putStr(m, 7);
                r.putStr(m, 8);
                r.putStr(m, 9);
                byte[] a = r.trimmed();
                auctions[g].put(id, a);
                st.changed(P_AUCTION, id);
                if (p != null) {
                    byte[] q = p.b;
                    int off = 0;
                    while (off < p.n) {
                        long bidder = getLong(q, off), price = getLong(q, off + 8), ts = getLong(q, off + 16);
                        int o1 = off + 24, o2 = skipStr(q, o1), o3 = skipStr(q, o2);
                        off = skipStr(q, o3);
                        emit(id, bidder, price, ts, getStr(q, o1), getStr(q, o2), getStr(q, o3), a);
                    }
                }
            } else {
                addDead(g, id);
            }
            if (p != null) {
                pending[g].remove(id);
                st.changed(P_PENDING, id);
            }
        }

        private void emit(long auction, long bidder, long price, long ts, StringData channel, StringData url,
                          StringData extra, byte[] a) {
            int o1 = 40, o2 = skipStr(a, o1), o3 = skipStr(a, o2);
            GenericRowData o = outRow;
            o.setField(0, auction);
            o.setField(1, bidder);
            o.setField(2, price);
            o.setField(3, channel);
            o.setField(4, url);
            o.setField(5, TimestampData.fromEpochMillis(ts));
            o.setField(6, extra);
            o.setField(7, getStr(a, o1));
            o.setField(8, getStr(a, o2));
            o.setField(9, getLong(a, 0));
            o.setField(10, getLong(a, 8));
            o.setField(11, TimestampData.fromEpochMillis(getLong(a, 16)));
            o.setField(12, TimestampData.fromEpochMillis(getLong(a, 24)));
            o.setField(13, getLong(a, 32));
            o.setField(14, 10L);
            o.setField(15, getStr(a, o3));
            output.collect(outRec.replace(o));
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }
}
