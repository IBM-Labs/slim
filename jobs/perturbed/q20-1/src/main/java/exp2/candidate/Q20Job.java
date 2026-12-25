// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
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
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Map;

/**
 * Nexmark q20 (bids joined with their auction, for auctions in category 10), see q20.sql.
 *
 * <p>Stage-3 summary per auction id: (category-10 auction row or none, pending bids). Under {@code unique_auction}
 * (guarded) a key's bids are emitted as soon as its auction is known and never stored; only bids that arrive before
 * their auction are buffered. A pre-filter chained to the source drops persons and projects the rest to a flat row
 * (non-category-10 auctions to their id only). The join keeps its state on the heap, snapshotted through
 * {@link OwnedState}.
 *
 * <p>Output: append-only stream, columns as in q20.sql.
 */
public final class Q20Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "bid_dateTime", "bid_extra", "itemName",
            "description", "initialBid", "reserve", "auction_dateTime", "expires", "seller", "category", "auction_extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(),
            new TimestampType(3), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType(),
            new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType(),
            Plumbing.varchar()});

    /** Record kinds of the flat projection. */
    static final int BID = 0, CAT10 = 1, OTHER = 2;

    /**
     * Flat projection: kind, id (auction id), l1..l5, s1..s3. Bid: bidder, price, dateTime; channel, url, extra.
     * Category-10 auction: initialBid, reserve, dateTime, expires, seller; itemName, description, extra. Other
     * auction: id only.
     */
    static final RowType REC = Plumbing.row(
        new String[] {"kind", "id", "l1", "l2", "l3", "l4", "l5", "s1", "s2", "s3"},
        new LogicalType[] {new IntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(),
            new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<RowData> rows = Plumbing.events(env, a)
            .flatMap(new Project())
            .returns(new Rec.Info())
            .name("project")
            .keyBy(new IdKey())
            .transform("join", InternalTypeInfo.of(OUT), new Join());

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    /** Key of the shuffle: the auction id. */
    static final class IdKey implements org.apache.flink.api.java.functions.KeySelector<Rec, Long> {
        @Override
        public Long getKey(Rec r) {
            return r.id;
        }
    }

    /** Pre-filter before the shuffle: drops persons, projects bids and auctions to the fields the summary keeps. */
    static final class Project extends RichFlatMapFunction<RowData, Rec> {
        /** Reused output record (object reuse; the shuffle serializes it before the next one). */
        private transient Rec r;

        @Override
        public void open(OpenContext ctx) {
            r = new Rec();
        }

        @Override
        public void flatMap(RowData e, Collector<Rec> out) {
            int t = e.getInt(Plumbing.EVENT_TYPE);
            Rec r = this.r;
            if (t == Plumbing.BID) {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                long aid = b.getLong(Plumbing.B_AUCTION);
                r.kind = BID;
                r.id = aid;
                r.l1 = b.getLong(Plumbing.B_BIDDER);
                r.l2 = b.getLong(Plumbing.B_PRICE);
                r.l3 = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
                r.s1 = b.getString(Plumbing.B_CHANNEL);
                r.s2 = b.getString(Plumbing.B_URL);
                r.s3 = b.getString(Plumbing.B_EXTRA);
                out.collect(r);
            } else if (t == Plumbing.AUCTION) {
                RowData x = e.getRow(Plumbing.AUCTION_ROW, 10);
                long aid = x.getLong(Plumbing.A_ID);
                r.id = aid;
                if (x.getLong(Plumbing.A_CATEGORY) == 10) {
                    r.kind = CAT10;
                    r.l1 = x.getLong(Plumbing.A_INITIAL_BID);
                    r.l2 = x.getLong(Plumbing.A_RESERVE);
                    r.l3 = x.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                    r.l4 = x.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond();
                    r.l5 = x.getLong(Plumbing.A_SELLER);
                    r.s1 = x.getString(Plumbing.A_ITEM_NAME);
                    r.s2 = x.getString(Plumbing.A_DESCRIPTION);
                    r.s3 = x.getString(Plumbing.A_EXTRA);
                } else {
                    r.kind = OTHER;
                }
                out.collect(r);
            }
        }
    }

    /** A bid buffered before its auction. */
    static final class Bid {
        long bidder, price, dateTime;
        byte[] channel, url, extra;
    }

    static final long P_SEEN = 0, P_AUCTION = 1, P_PENDING = 2;

    /**
     * Keyed by auction id. {@code dead}: auction ids seen outside category 10 (primitive set), OwnedState part 0;
     * {@code auctions}: id -> address of the packed category-10 row in {@code arena} (append-only 16 MB chunks), part 1. {@code pending}: id -> bids before the
     * auction; part 2. The unique_auction guard throws on the second auction of an id.
     */
    static final class Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Rec, RowData> {
        private transient LongSet dead;
        private transient LongLongMap auctions;
        private transient Arena arena;
        private transient LongMap<ArrayList<Bid>> pending;
        private transient OwnedState st;
        private transient StreamRecord<RowData> out;
        /** Reused output row (object reuse; the chained sink consumes it before the next one). */
        private transient OutRow o;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            dead = new LongSet(1 << 16);
            auctions = new LongLongMap(1 << 16);
            arena = new Arena();
            pending = new LongMap<>(1 << 12);
            out = new StreamRecord<>(null);
            o = new OutRow();
            st = OwnedState.create(this, "join", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                    if (part == P_PENDING) {
                        ArrayList<Bid> l = pending.get(id);
                        if (l == null) return false;
                        o.writeInt(l.size());
                        for (Bid b : l) {
                            o.writeLong(b.bidder);
                            o.writeLong(b.price);
                            o.writeLong(b.dateTime);
                            writeBytes(o, b.channel);
                            writeBytes(o, b.url);
                            writeBytes(o, b.extra);
                        }
                        return true;
                    }
                    if (part == P_SEEN) {
                        if (!dead.contains(id)) return false;
                        o.writeByte(0);
                        return true;
                    }
                    long a = auctions.get(id);
                    if (a < 0) return false;
                    byte[] x = arena.chunk(a);
                    int p = Arena.offset(a);
                    int n = rowLen(x, p);
                    o.writeInt(n);
                    o.write(x, p, n);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == P_SEEN) {
                        in.readByte();
                        dead.add(id);
                    } else if (part == P_AUCTION) {
                        int n = in.readInt();
                        long a = arena.alloc(n);
                        in.readFully(arena.chunk(a), Arena.offset(a), n);
                        auctions.put(id, a);
                    } else {
                        int n = in.readInt();
                        ArrayList<Bid> l = new ArrayList<>(n);
                        for (int i = 0; i < n; i++) {
                            Bid b = new Bid();
                            b.bidder = in.readLong();
                            b.price = in.readLong();
                            b.dateTime = in.readLong();
                            b.channel = readBytes(in);
                            b.url = readBytes(in);
                            b.extra = readBytes(in);
                            l.add(b);
                        }
                        pending.put(id, l);
                    }
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Rec> rec) throws Exception {
            Rec r = rec.getValue();
            int kind = r.kind;
            long id = r.id;
            if (kind == BID) {
                long a = auctions.get(id);
                if (a >= 0) {
                    emit(id, r.l1, r.l2, r.b1, r.b2, r.l3, r.b3, a);
                    return;
                }
                if (dead.contains(id)) return;
                Bid b = new Bid();
                b.bidder = r.l1;
                b.price = r.l2;
                b.dateTime = r.l3;
                b.channel = r.b1;
                b.url = r.b2;
                b.extra = r.b3;
                ArrayList<Bid> l = pending.get(id);
                if (l == null) {
                    l = new ArrayList<>(2);
                    pending.put(id, l);
                }
                l.add(b);
                st.changed(P_PENDING, id);
                return;
            }
            if (auctions.get(id) >= 0 || dead.contains(id)) {
                throw new IllegalStateException("guard: unique_auction: auction id " + id + " seen a second time");
            }
            ArrayList<Bid> l = pending.get(id);
            if (kind == CAT10) {
                long x = pack(r, arena);
                auctions.put(id, x);
                st.changed(P_AUCTION, id);
                if (l != null) {
                    for (Bid b : l) {
                        emit(id, b.bidder, b.price, b.channel, b.url, b.dateTime, b.extra, x);
                    }
                }
            } else {
                dead.add(id);
                st.changed(P_SEEN, id);
            }
            if (l != null) {
                pending.remove(id);
                st.changed(P_PENDING, id);
            }
        }

        private void emit(long id, long bidder, long price, byte[] channel, byte[] url, long bidTime,
                          byte[] bidExtra, long a) {
            OutRow o = this.o;
            o.auction = id;
            o.bidder = bidder;
            o.price = price;
            o.channel = channel;
            o.url = url;
            o.bidTime = bidTime;
            o.bidExtra = bidExtra;
            o.x = arena.chunk(a);
            o.xp = Arena.offset(a);
            output.collect(out.replace(o));
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }

    /** A category-10 auction row packed into the arena: initialBid, reserve, dateTime, expires, seller; 3 x (len or -1, UTF-8). */
    static long pack(Rec r, Arena arena) {
        byte[] a = r.b1, b = r.b2, c = r.b3;
        long addr = arena.alloc(40 + 12 + len(a) + len(b) + len(c));
        byte[] x = arena.chunk(addr);
        int p = Arena.offset(addr);
        putLong(x, p, r.l1);
        putLong(x, p + 8, r.l2);
        putLong(x, p + 16, r.l3);
        putLong(x, p + 24, r.l4);
        putLong(x, p + 32, r.l5);
        p += 40;
        for (byte[] s : new byte[][] {a, b, c}) {
            putInt(x, p, s == null ? -1 : s.length);
            p += 4;
            if (s != null) {
                System.arraycopy(s, 0, x, p, s.length);
                p += s.length;
            }
        }
        return addr;
    }

    /** Length of the packed row at x[p..]. */
    static int rowLen(byte[] x, int p) {
        int q = p + 40;
        for (int k = 0; k < 3; k++) {
            int n = getInt(x, q);
            q += 4 + Math.max(n, 0);
        }
        return q - p;
    }

    private static int len(byte[] b) {
        return b == null ? 0 : b.length;
    }

    static void putLong(byte[] x, int p, long v) {
        for (int i = 0; i < 8; i++) x[p + i] = (byte) (v >>> (56 - 8 * i));
    }

    static long getLong(byte[] x, int p) {
        long v = 0;
        for (int i = 0; i < 8; i++) v = (v << 8) | (x[p + i] & 0xff);
        return v;
    }

    static void putInt(byte[] x, int p, int v) {
        for (int i = 0; i < 4; i++) x[p + i] = (byte) (v >>> (24 - 8 * i));
    }

    static int getInt(byte[] x, int p) {
        int v = 0;
        for (int i = 0; i < 4; i++) v = (v << 8) | (x[p + i] & 0xff);
        return v;
    }

    static byte[] bytes(StringData s) {
        return s == null ? null : s.toBytes();
    }

    static StringData str(byte[] b) {
        return b == null ? null : StringData.fromBytes(b);
    }

    static void writeBytes(DataOutputView o, byte[] b) throws IOException {
        if (b == null) {
            o.writeInt(-1);
            return;
        }
        o.writeInt(b.length);
        o.write(b);
    }

    static byte[] readBytes(DataInputView in) throws IOException {
        int n = in.readInt();
        if (n < 0) return null;
        byte[] b = new byte[n];
        in.readFully(b);
        return b;
    }
}
