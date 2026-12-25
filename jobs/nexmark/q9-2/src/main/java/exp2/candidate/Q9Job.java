// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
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
 * Nexmark q9 (winning bid per auction), see q9.sql and stages 1-4.
 *
 * <p>Plan: a projection chained to the source (drops persons, keeps only the fields the summaries need; it never
 * drops an auction or a bid, so a record a guard sets aside changes nothing upstream of its guard),
 * then one keyed heap operator, keyed by {@code auctionId >> 6} so that a key group owns whole blocks of 64 ids.
 * Per auction it keeps the join summary (the auction row, or the pending bids while it is unknown) fused with the
 * rank summary (the best qualifying bid). Under {@code no_late_records} an auction is retired once the watermark
 * reaches its {@code expires}, a pending bid once the watermark reaches its {@code dateTime}. The
 * {@code auction_unique} guard is a bitset of seen ids, one 64-bit mask per block, kept forever.
 *
 * <p>Output: upsert stream keyed by {@code id}; a winner is emitted when it is final (retirement), and changed
 * winners of live auctions before every checkpoint barrier and at end of input.
 */
public final class Q9Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"id", "itemName", "description", "initialBid", "reserve", "dateTime", "expires", "seller",
            "category", "extra", "auction", "bidder", "price", "bid_dateTime", "bid_extra"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType(),
            new BigIntType(), new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType(),
            Plumbing.varchar(), new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3),
            Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<Ev> slim = Plumbing.events(env, a)
            .flatMap(new Project())
            .returns(Ev.TYPE)
            .name("project");

        DataStream<RowData> rows = slim
            .keyBy(r -> r.id >> BLOCK_BITS)
            .transform("winner", InternalTypeInfo.of(OUT), new Winner());

        Plumbing.sink(rows, OUT, new String[] {"id"}, a);
        env.execute(a.get("job-name"));
    }

    static final int BLOCK_BITS = 6;

    /** Drops persons; projects auctions and bids to the fields the summaries keep. The output row is reused. */
    static final class Project extends RichFlatMapFunction<RowData, Ev> {
        private transient Ev o;

        @Override
        public void flatMap(RowData e, Collector<Ev> out) {
            if (o == null) {
                o = new Ev();
            }
            int kind = e.getInt(Plumbing.EVENT_TYPE);
            if (kind == Plumbing.AUCTION) {
                RowData x = e.getRow(Plumbing.AUCTION_ROW, 10);
                long aid = x.getLong(Plumbing.A_ID);
                long t = x.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                long exp = x.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond();
                o.kind = kind;
                o.id = aid;
                o.t = t;
                o.expires = exp;
                o.price = 0L;
                o.bidder = 0L;
                o.initialBid = x.getLong(Plumbing.A_INITIAL_BID);
                o.reserve = x.getLong(Plumbing.A_RESERVE);
                o.seller = x.getLong(Plumbing.A_SELLER);
                o.category = x.getLong(Plumbing.A_CATEGORY);
                o.blob = pack(bytes(x, Plumbing.A_ITEM_NAME), bytes(x, Plumbing.A_DESCRIPTION),
                    bytes(x, Plumbing.A_EXTRA));
                out.collect(o);
            } else if (kind == Plumbing.BID) {
                RowData x = e.getRow(Plumbing.BID_ROW, 7);
                long aid = x.getLong(Plumbing.B_AUCTION);
                long t = x.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
                long price = x.getLong(Plumbing.B_PRICE);
                o.kind = kind;
                o.id = aid;
                o.t = t;
                o.expires = 0L;
                o.price = price;
                o.bidder = x.getLong(Plumbing.B_BIDDER);
                o.blob = bytes(x, Plumbing.B_EXTRA);
                out.collect(o);
            }
        }

        private static byte[] bytes(RowData x, int f) {
            return x.isNullAt(f) ? null : x.getString(f).toBytes();
        }
    }

    /** Packs three nullable strings: per string an int length (-1 for null), then its bytes. */
    static byte[] pack(byte[] a, byte[] b, byte[] c) {
        int n = 12 + (a == null ? 0 : a.length) + (b == null ? 0 : b.length) + (c == null ? 0 : c.length);
        byte[] r = new byte[n];
        int p = put(r, 0, a);
        p = put(r, p, b);
        put(r, p, c);
        return r;
    }

    private static int put(byte[] r, int p, byte[] a) {
        int n = a == null ? -1 : a.length;
        r[p] = (byte) (n >>> 24);
        r[p + 1] = (byte) (n >>> 16);
        r[p + 2] = (byte) (n >>> 8);
        r[p + 3] = (byte) n;
        p += 4;
        if (a != null) {
            System.arraycopy(a, 0, r, p, a.length);
            p += a.length;
        }
        return p;
    }

    /** The three strings of a packed blob. */
    static StringData[] unpack(byte[] r) {
        StringData[] out = new StringData[3];
        int p = 0;
        for (int k = 0; k < 3; k++) {
            int n = ((r[p] & 0xff) << 24) | ((r[p + 1] & 0xff) << 16) | ((r[p + 2] & 0xff) << 8) | (r[p + 3] & 0xff);
            p += 4;
            if (n >= 0) {
                out[k] = StringData.fromBytes(r, p, n);
                p += n;
            }
        }
        return out;
    }

    /** A live auction: the join summary's auction row fused with the rank summary's winner. */
    static final class Auc {
        long id, t, expires, initialBid, reserve, seller, category;
        byte[] blob;
        boolean hasBest;
        long bPrice, bT, bBidder;
        byte[] bExtra;
        boolean dirty;
    }

    /** A bid waiting for its auction. */
    static final class Pend {
        long price, t, bidder;
        byte[] extra;
    }

    static final long P_AUC = 0, P_SEEN = 1, P_PEND = 2;

    static final class Winner extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Ev, RowData>, BoundedOneInput {

        private transient Prim.LongObjMap<Auc> live;
        private transient Prim.LongObjMap<ArrayList<Pend>> pending;
        /** Seen auction ids: block (id >> 6) -> 64-bit mask. */
        private transient LongLongMap seen;
        /** (expires, id) of live auctions, for retirement. */
        private transient Prim.PairHeap aucQ;
        /** (bid time, auction id) of pending bids, for retirement. */
        private transient Prim.PairHeap pendQ;
        private transient ArrayList<Auc> dirty;
        private transient OwnedState st;
        private transient long wm;
        private transient GenericRowData outRow;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            live = new Prim.LongObjMap<>(1 << 14);
            pending = new Prim.LongObjMap<>(1 << 12);
            seen = new LongLongMap(1 << 12);
            aucQ = new Prim.PairHeap();
            pendQ = new Prim.PairHeap();
            dirty = new ArrayList<>();
            wm = Long.MIN_VALUE;
            st = OwnedState.create(this, "q9", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == P_AUC) {
                        Auc a = live.get(id);
                        if (a == null) {
                            return false;
                        }
                        out.writeLong(a.t);
                        out.writeLong(a.expires);
                        out.writeLong(a.initialBid);
                        out.writeLong(a.reserve);
                        out.writeLong(a.seller);
                        out.writeLong(a.category);
                        writeStr(out, a.blob);
                        out.writeBoolean(a.hasBest);
                        if (a.hasBest) {
                            out.writeLong(a.bPrice);
                            out.writeLong(a.bT);
                            out.writeLong(a.bBidder);
                            writeStr(out, a.bExtra);
                        }
                        return true;
                    } else if (part == P_SEEN) {
                        if (!seen.contains(id)) {
                            return false;
                        }
                        out.writeLong(seen.get(id));
                        return true;
                    } else {
                        ArrayList<Pend> l = pending.get(id);
                        if (l == null || l.isEmpty()) {
                            return false;
                        }
                        out.writeInt(l.size());
                        for (Pend p : l) {
                            out.writeLong(p.price);
                            out.writeLong(p.t);
                            out.writeLong(p.bidder);
                            writeStr(out, p.extra);
                        }
                        return true;
                    }
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == P_AUC) {
                        Auc a = new Auc();
                        a.id = id;
                        a.t = in.readLong();
                        a.expires = in.readLong();
                        a.initialBid = in.readLong();
                        a.reserve = in.readLong();
                        a.seller = in.readLong();
                        a.category = in.readLong();
                        a.blob = readStr(in);
                        a.hasBest = in.readBoolean();
                        if (a.hasBest) {
                            a.bPrice = in.readLong();
                            a.bT = in.readLong();
                            a.bBidder = in.readLong();
                            a.bExtra = readStr(in);
                        }
                        live.put(id, a);
                        aucQ.add(a.expires, id);
                    } else if (part == P_SEEN) {
                        seen.put(id, seen.get(id) | in.readLong());
                    } else {
                        int n = in.readInt();
                        ArrayList<Pend> l = new ArrayList<>(n);
                        for (int i = 0; i < n; i++) {
                            Pend p = new Pend();
                            p.price = in.readLong();
                            p.t = in.readLong();
                            p.bidder = in.readLong();
                            p.extra = readStr(in);
                            l.add(p);
                            pendQ.add(p.t, id);
                        }
                        pending.put(id, l);
                    }
                }
            });
        }

        static void writeStr(DataOutputView out, byte[] b) throws IOException {
            if (b == null) {
                out.writeInt(-1);
                return;
            }
            out.writeInt(b.length);
            out.write(b);
        }

        static byte[] readStr(DataInputView in) throws IOException {
            int n = in.readInt();
            if (n < 0) {
                return null;
            }
            byte[] b = new byte[n];
            in.readFully(b);
            return b;
        }

        @Override
        public void processElement(StreamRecord<Ev> r) throws Exception {
            Ev e = r.getValue();
            long id = e.id;
            long t = e.t;
            if (e.kind == Plumbing.AUCTION) {
                long block = id >> BLOCK_BITS;
                long bit = 1L << (id & 63);
                long mask = seen.get(block);
                if ((mask & bit) != 0) {
                    throw new IllegalStateException("guard: auction_unique: auction " + id + " seen twice");
                }
                if (t <= wm) {
                    throw new IllegalStateException("guard: no_late_records: auction " + id + " at " + t
                        + " not after watermark " + wm);
                }
                seen.put(block, mask | bit);
                st.changed(P_SEEN, block);
                Auc a = new Auc();
                a.id = id;
                a.t = t;
                a.expires = e.expires;
                a.initialBid = e.initialBid;
                a.reserve = e.reserve;
                a.seller = e.seller;
                a.category = e.category;
                a.blob = e.blob;
                ArrayList<Pend> l = pending.remove(id);
                if (l != null) {
                    for (Pend p : l) {
                        offer(a, p.price, p.t, p.bidder, p.extra);
                    }
                    st.changed(P_PEND, id);
                }
                live.put(id, a);
                aucQ.add(a.expires, id);
                st.changed(P_AUC, id);
            } else {
                Auc a = live.get(id);
                if (a != null) {
                    if (offer(a, e.price, t, e.bidder, e.blob)) {
                        st.changed(P_AUC, id);
                    }
                    return;
                }
                if ((seen.get(id >> BLOCK_BITS) & (1L << (id & 63))) != 0) {
                    // the auction was retired (the watermark reached its expires)
                    if (t <= wm) {
                        throw new IllegalStateException("guard: no_late_records: bid for retired auction " + id
                            + " at " + t + " not after watermark " + wm);
                    }
                    return; // t > wm >= expires: cannot qualify
                }
                if (t <= wm) {
                    // auction unseen: any auction it could join has dateTime <= t <= wm and is stopped by its guard
                    return;
                }
                Pend p = new Pend();
                p.price = e.price;
                p.t = t;
                p.bidder = e.bidder;
                p.extra = e.blob;
                ArrayList<Pend> pl = pending.get(id);
                if (pl == null) {
                    pl = new ArrayList<>(2);
                    pending.put(id, pl);
                }
                pl.add(p);
                pendQ.add(t, id);
                st.changed(P_PEND, id);
            }
        }

        /** Rank summary update: b becomes the winner if it qualifies and beats the current one. */
        private boolean offer(Auc a, long price, long t, long bidder, byte[] extra) {
            if (t < a.t || t > a.expires) {
                return false;
            }
            if (a.hasBest && (price < a.bPrice || (price == a.bPrice && t >= a.bT))) {
                return false;
            }
            a.hasBest = true;
            a.bPrice = price;
            a.bT = t;
            a.bBidder = bidder;
            a.bExtra = extra;
            if (!a.dirty) {
                a.dirty = true;
                dirty.add(a);
            }
            return true;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            if (w > wm) {
                wm = w;
                retire();
            }
            super.processWatermark(mark);
        }

        private void retire() {
            while (!aucQ.isEmpty() && aucQ.peekKey() <= wm) {
                long id = aucQ.peekValue();
                aucQ.poll();
                Auc a = live.remove(id);
                if (a == null) {
                    continue;
                }
                if (a.dirty) {
                    emit(a);
                    a.dirty = false;
                }
                st.changedIn(st.keyGroupOf(id >> BLOCK_BITS), P_AUC, id);
            }
            while (!pendQ.isEmpty() && pendQ.peekKey() <= wm) {
                long id = pendQ.peekValue();
                pendQ.poll();
                ArrayList<Pend> l = pending.get(id);
                if (l == null) {
                    continue;
                }
                l.removeIf(p -> p.t <= wm);
                if (l.isEmpty()) {
                    pending.remove(id);
                }
                st.changedIn(st.keyGroupOf(id >> BLOCK_BITS), P_PEND, id);
            }
        }

        private void flush() {
            for (Auc a : dirty) {
                if (a.dirty) {
                    emit(a);
                    a.dirty = false;
                }
            }
            dirty.clear();
        }

        private void emit(Auc a) {
            GenericRowData o = new GenericRowData(15);
            StringData[] str = unpack(a.blob);
            o.setField(0, a.id);
            o.setField(1, str[0]);
            o.setField(2, str[1]);
            o.setField(3, a.initialBid);
            o.setField(4, a.reserve);
            o.setField(5, TimestampData.fromEpochMillis(a.t));
            o.setField(6, TimestampData.fromEpochMillis(a.expires));
            o.setField(7, a.seller);
            o.setField(8, a.category);
            o.setField(9, str[2]);
            o.setField(10, a.id);
            o.setField(11, a.bBidder);
            o.setField(12, a.bPrice);
            o.setField(13, TimestampData.fromEpochMillis(a.bT));
            o.setField(14, a.bExtra == null ? null : StringData.fromBytes(a.bExtra));
            output.collect(new StreamRecord<>(o));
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
        }

        @Override
        public void endInput() {
            flush();
        }
    }

    /** Open-addressing long -> long map (0 = absent value). Keys must not be Long.MIN_VALUE. */
    static final class LongLongMap {
        private static final long EMPTY = Long.MIN_VALUE;
        private long[] keys;
        private long[] vals;
        private int size;

        LongLongMap(int cap) {
            keys = new long[cap];
            vals = new long[cap];
            java.util.Arrays.fill(keys, EMPTY);
        }

        private static int mix(long k) {
            long h = k * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        private int slot(long k) {
            int m = keys.length - 1;
            int i = mix(k) & m;
            while (keys[i] != EMPTY && keys[i] != k) {
                i = (i + 1) & m;
            }
            return i;
        }

        boolean contains(long k) {
            return keys[slot(k)] == k;
        }

        long get(long k) {
            int i = slot(k);
            return keys[i] == k ? vals[i] : 0L;
        }

        void put(long k, long v) {
            int i = slot(k);
            if (keys[i] != k) {
                keys[i] = k;
                size++;
                if (size * 2 > keys.length) {
                    vals[i] = v;
                    grow();
                    return;
                }
            }
            vals[i] = v;
        }

        private void grow() {
            long[] ok = keys, ov = vals;
            keys = new long[ok.length * 2];
            vals = new long[ok.length * 2];
            java.util.Arrays.fill(keys, EMPTY);
            for (int j = 0; j < ok.length; j++) {
                if (ok[j] != EMPTY) {
                    int i = slot(ok[j]);
                    keys[i] = ok[j];
                    vals[i] = ov[j];
                }
            }
        }
    }
}
