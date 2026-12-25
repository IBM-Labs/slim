// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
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
import java.util.ArrayList;
import java.util.Map;

/**
 * Nexmark q9 (winning bid per auction), see q9.sql and stages 1-4.
 *
 * <p>Persons are dropped and auctions/bids projected to {@link Ev} before the shuffle (chained to the source). One
 * fused join+top1 operator keyed by auction id keeps, on the heap and checkpointed through {@link OwnedState}:
 * part 0, open auctions (row + best bid); part 1, bids whose auction has not arrived; part 2, the retired auction ids
 * (bitmap pages per key group). An auction is final and evicted once the watermark reaches its expires
 * (no_split_late); early bids are dropped once the watermark reaches their dateTime.
 *
 * <p>Guards: auction_unique (an auction id live or retired); no_split_late (an auction at or behind the watermark, or
 * a bid at or behind the watermark for a retired auction). A late bid of an unknown auction is dropped: an auction it
 * could match would have dateTime at or behind the watermark and stop the job.
 *
 * <p>Output: upsert stream keyed by {@code id}; a changed winner is emitted before each checkpoint and at eviction.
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

        DataStream<Ev> events = Plumbing.events(env, a)
            .flatMap(new Project())
            .returns(new EvType())
            .name("project");

        DataStream<RowData> rows = events
            .keyBy(new ById())
            .transform("winner", InternalTypeInfo.of(OUT), new Winner());

        Plumbing.sink(rows, OUT, new String[] {"id"}, a);
        env.execute(a.get("job-name"));
    }

    static final class ById implements KeySelector<Ev, Long> {
        @Override
        public Long getKey(Ev e) {
            return e.id;
        }
    }

    /**
     * Drops persons and projects auctions and bids. It keeps no state: a bid filter that relied on a cached auction
     * would act on an auction record that the winner's auction_unique guard may still reject.
     */
    static final class Project implements FlatMapFunction<RowData, Ev> {
        private final Ev ev = new Ev();

        @Override
        public void flatMap(RowData e, Collector<Ev> out) {
            int type = e.getInt(Plumbing.EVENT_TYPE);
            if (type == Plumbing.AUCTION) {
                RowData r = e.getRow(Plumbing.AUCTION_ROW, 10);
                ev.auction = true;
                ev.id = r.getLong(Plumbing.A_ID);
                ev.dt = r.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                ev.x = r.getTimestamp(Plumbing.A_EXPIRES, 3).getMillisecond();
                ev.bidder = 0;
                ev.initialBid = lng(r, Plumbing.A_INITIAL_BID);
                ev.reserve = lng(r, Plumbing.A_RESERVE);
                ev.seller = lng(r, Plumbing.A_SELLER);
                ev.category = lng(r, Plumbing.A_CATEGORY);
                ev.s1 = str(r, Plumbing.A_ITEM_NAME);
                ev.s2 = str(r, Plumbing.A_DESCRIPTION);
                ev.s3 = str(r, Plumbing.A_EXTRA);
                out.collect(ev);
            } else if (type == Plumbing.BID) {
                RowData r = e.getRow(Plumbing.BID_ROW, 7);
                ev.auction = false;
                long id = r.getLong(Plumbing.B_AUCTION);
                long t = r.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
                long p = r.getLong(Plumbing.B_PRICE);
                ev.id = id;
                ev.dt = t;
                ev.x = p;
                ev.bidder = r.getLong(Plumbing.B_BIDDER);
                ev.initialBid = ev.reserve = ev.seller = ev.category = null;
                ev.s1 = ev.s2 = null;
                ev.s3 = str(r, Plumbing.B_EXTRA);
                out.collect(ev);
            }
        }

        private static Long lng(RowData r, int i) {
            return r.isNullAt(i) ? null : r.getLong(i);
        }

        private static byte[] str(RowData r, int i) {
            return r.isNullAt(i) ? null : r.getString(i).toBytes();
        }
    }

    /** An open auction and its current best bid. */
    static final class Auc {
        long id, dt, exp;
        Long initialBid, reserve, seller, category;
        byte[] itemName, description, extra;
        boolean hasBest, pending;
        /** Snapshot epoch of the last OwnedState mark (0: restored, not marked since). */
        long mark;
        long bidder, price, bdt;
        byte[] bextra;
    }

    /** Bids of an auction that has not arrived yet, in arrival order. */
    static final class Early {
        long[] bidder = new long[2], price = new long[2], dt = new long[2];
        byte[][] extra = new byte[2][];
        int n;
        long mark;

        void add(long b, long p, long t, byte[] x) {
            if (n == dt.length) {
                bidder = java.util.Arrays.copyOf(bidder, n * 2);
                price = java.util.Arrays.copyOf(price, n * 2);
                dt = java.util.Arrays.copyOf(dt, n * 2);
                extra = java.util.Arrays.copyOf(extra, n * 2);
            }
            bidder[n] = b; price[n] = p; dt[n] = t; extra[n] = x; n++;
        }

        /** Drops bids dated at or before w; returns whether any was dropped. */
        boolean dropUpTo(long w) {
            int k = 0;
            for (int i = 0; i < n; i++) {
                if (dt[i] > w) {
                    bidder[k] = bidder[i]; price[k] = price[i]; dt[k] = dt[i]; extra[k] = extra[i]; k++;
                }
            }
            for (int i = k; i < n; i++) extra[i] = null;
            boolean changed = k != n;
            n = k;
            return changed;
        }
    }

    /** Sorted set of 16-bit offsets (ids of one page and key group). */
    static final class Page {
        char[] o = new char[4];
        int n;
        long mark;

        int find(char c) {
            if (n > 0 && o[n - 1] == c) return n - 1;
            return java.util.Arrays.binarySearch(o, 0, n, c);
        }

        void add(char c) {
            if (n > 0 && o[n - 1] < c) {
                if (n == o.length) o = java.util.Arrays.copyOf(o, n * 2);
                o[n++] = c;
                return;
            }
            int i = java.util.Arrays.binarySearch(o, 0, n, c);
            if (i >= 0) return;
            i = -i - 1;
            if (n == o.length) o = java.util.Arrays.copyOf(o, n * 2);
            System.arraycopy(o, i, o, i + 1, n - i);
            o[i] = c;
            n++;
        }
    }

    static final class Winner extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Ev, RowData> {
        private static final long P_AUC = 0, P_EARLY = 1, P_RETIRED = 2;
        private static final int PAGE_BITS = 16;

        private transient LongMap<Auc> auctions;
        private transient LongMap<Early> early;
        /** (page << 7 | keyGroup) -> retired ids of the page in the key group, as sorted 16-bit offsets. */
        private transient LongMap<Page> retired;
        private transient LongHeap expiry, earlyExpiry;
        private transient ArrayList<Auc> pending;
        private transient OwnedState st;
        private transient StreamRecord<RowData> outRec;
        private long wm = Long.MIN_VALUE;
        /**
         * Incremented at each snapshot, which consumes OwnedState's marks: an entry already marked in the current epoch
         * needs no further mark (the codec writes its value, or its absence, at the snapshot).
         */
        private transient long epoch;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            auctions = new LongMap<>();
            early = new LongMap<>();
            retired = new LongMap<>();
            expiry = new LongHeap();
            earlyExpiry = new LongHeap();
            pending = new ArrayList<>();
            outRec = new StreamRecord<>(null);
            epoch = 1;
            st = OwnedState.create(this, "q9", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == P_AUC) {
                        Auc a = auctions.get(id);
                        if (a == null) return false;
                        writeAuc(a, out);
                        return true;
                    } else if (part == P_EARLY) {
                        Early e = early.get(id);
                        if (e == null || e.n == 0) return false;
                        out.writeInt(e.n);
                        for (int i = 0; i < e.n; i++) {
                            out.writeLong(e.bidder[i]); out.writeLong(e.price[i]); out.writeLong(e.dt[i]);
                            writeStr(e.extra[i], out);
                        }
                        return true;
                    } else {
                        Page pg = retired.get((id << 7) | kg);
                        if (pg == null) return false;
                        out.writeInt(pg.n);
                        for (int i = 0; i < pg.n; i++) out.writeChar(pg.o[i]);
                        return true;
                    }
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == P_AUC) {
                        Auc a = readAuc(id, in);
                        auctions.put(id, a);
                        expiry.push(a.exp, id);
                    } else if (part == P_EARLY) {
                        Early e = new Early();
                        int n = in.readInt();
                        for (int i = 0; i < n; i++) {
                            long b = in.readLong(), p = in.readLong(), t = in.readLong();
                            e.add(b, p, t, readStr(in));
                            earlyExpiry.push(t, id);
                        }
                        early.put(id, e);
                    } else {
                        Page pg = new Page();
                        int n = in.readInt();
                        pg.o = new char[Math.max(4, n)];
                        for (int i = 0; i < n; i++) pg.o[i] = in.readChar();
                        pg.n = n;
                        retired.put((id << 7) | kg, pg);
                    }
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Ev> r) throws Exception {
            Ev e = r.getValue();
            long id = e.id;
            if (e.auction) {
                int kg = st.currentKeyGroup();
                if (auctions.get(id) != null || isRetired(kg, id)) {
                    throw new IllegalStateException("guard: auction_unique: auction id " + id + " seen twice");
                }
                if (e.dt <= wm) {
                    throw new IllegalStateException("guard: no_split_late: auction " + id + " dated " + e.dt
                        + " at or behind the watermark " + wm);
                }
                Auc a = new Auc();
                a.id = id; a.dt = e.dt; a.exp = e.x;
                a.initialBid = e.initialBid; a.reserve = e.reserve; a.seller = e.seller; a.category = e.category;
                a.itemName = e.s1; a.description = e.s2; a.extra = e.s3;
                Early eb = early.get(id);
                if (eb != null) {
                    for (int i = 0; i < eb.n; i++) {
                        offer(a, eb.bidder[i], eb.price[i], eb.dt[i], eb.extra[i]);
                    }
                    early.remove(id);
                    if (eb.mark != epoch) st.changed(P_EARLY, id);
                }
                auctions.put(id, a);
                expiry.push(a.exp, id);
                a.mark = epoch;
                st.changed(P_AUC, id);
            } else {
                Auc a = auctions.get(id);
                if (a != null) {
                    if (offer(a, e.bidder, e.x, e.dt, e.s3) && a.mark != epoch) {
                        a.mark = epoch;
                        st.changed(P_AUC, id);
                    }
                } else if (isRetired(st.currentKeyGroup(), id)) {
                    if (e.dt <= wm) {
                        throw new IllegalStateException("guard: no_split_late: bid for retired auction " + id
                            + " dated " + e.dt + " at or behind the watermark " + wm);
                    }
                    // ahead of the watermark, so after the retired auction's expires: never matches
                } else if (e.dt > wm) {
                    Early eb = early.get(id);
                    if (eb == null) {
                        eb = new Early();
                        early.put(id, eb);
                    }
                    eb.add(e.bidder, e.x, e.dt, e.s3);
                    earlyExpiry.push(e.dt, id);
                    if (eb.mark != epoch) {
                        eb.mark = epoch;
                        st.changed(P_EARLY, id);
                    }
                }
                // else: a late bid of an unknown auction; any auction it could match is late and stops the job
            }
        }

        /** Folds a bid into the auction's best (strictly better only); returns whether the best changed. */
        private boolean offer(Auc a, long bidder, long price, long t, byte[] extra) {
            if (t < a.dt || t > a.exp) return false;
            if (a.hasBest && (price < a.price || (price == a.price && t >= a.bdt))) return false;
            a.hasBest = true;
            a.bidder = bidder; a.price = price; a.bdt = t; a.bextra = extra;
            if (!a.pending) {
                a.pending = true;
                pending.add(a);
            }
            return true;
        }

        private boolean isRetired(int kg, long id) {
            Page pg = retired.get(((id >>> PAGE_BITS) << 7) | kg);
            return pg != null && pg.find((char) (id & ((1 << PAGE_BITS) - 1))) >= 0;
        }

        private void retire(int kg, long id) {
            long page = id >>> PAGE_BITS;
            long key = (page << 7) | kg;
            Page pg = retired.get(key);
            if (pg == null) {
                pg = new Page();
                retired.put(key, pg);
            }
            pg.add((char) (id & ((1 << PAGE_BITS) - 1)));
            if (pg.mark != epoch) {
                pg.mark = epoch;
                st.changedIn(kg, P_RETIRED, page);
            }
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            if (w > wm) {
                wm = w;
                while (expiry.size() > 0 && expiry.minTime() <= w) {
                    long id = expiry.minId();
                    expiry.pop();
                    Auc a = auctions.get(id);
                    if (a == null) continue;
                    if (a.pending) {
                        emit(a);
                    }
                    auctions.remove(id);
                    int kg = st.keyGroupOf(id);
                    if (a.mark != epoch) st.changedIn(kg, P_AUC, id);
                    retire(kg, id);
                }
                while (earlyExpiry.size() > 0 && earlyExpiry.minTime() <= w) {
                    long id = earlyExpiry.minId();
                    earlyExpiry.pop();
                    Early eb = early.get(id);
                    if (eb == null) continue;
                    if (eb.dropUpTo(w)) {
                        if (eb.n == 0) early.remove(id);
                        if (eb.mark != epoch) {
                            eb.mark = epoch;
                            st.changedIn(st.keyGroupOf(id), P_EARLY, id);
                        }
                    }
                }
            }
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            super.prepareSnapshotPreBarrier(checkpointId);
            for (Auc a : pending) {
                if (a.pending) emit(a);
            }
            pending.clear();
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
            epoch++;
        }

        private void emit(Auc a) {
            a.pending = false;
            GenericRowData r = new GenericRowData(15);
            r.setField(0, a.id);
            r.setField(1, sd(a.itemName));
            r.setField(2, sd(a.description));
            r.setField(3, a.initialBid);
            r.setField(4, a.reserve);
            r.setField(5, TimestampData.fromEpochMillis(a.dt));
            r.setField(6, TimestampData.fromEpochMillis(a.exp));
            r.setField(7, a.seller);
            r.setField(8, a.category);
            r.setField(9, sd(a.extra));
            r.setField(10, a.id);
            r.setField(11, a.bidder);
            r.setField(12, a.price);
            r.setField(13, TimestampData.fromEpochMillis(a.bdt));
            r.setField(14, sd(a.bextra));
            output.collect(outRec.replace(r));
        }

        private static StringData sd(byte[] s) {
            return s == null ? null : StringData.fromBytes(s);
        }

        private static void writeAuc(Auc a, DataOutputView out) throws IOException {
            out.writeLong(a.dt); out.writeLong(a.exp);
            writeLng(a.initialBid, out); writeLng(a.reserve, out); writeLng(a.seller, out); writeLng(a.category, out);
            writeStr(a.itemName, out); writeStr(a.description, out); writeStr(a.extra, out);
            out.writeBoolean(a.hasBest);
            if (a.hasBest) {
                out.writeLong(a.bidder); out.writeLong(a.price); out.writeLong(a.bdt);
                writeStr(a.bextra, out);
            }
        }

        private static Auc readAuc(long id, DataInputView in) throws IOException {
            Auc a = new Auc();
            a.id = id; a.dt = in.readLong(); a.exp = in.readLong();
            a.initialBid = readLng(in); a.reserve = readLng(in); a.seller = readLng(in); a.category = readLng(in);
            a.itemName = readStr(in); a.description = readStr(in); a.extra = readStr(in);
            a.hasBest = in.readBoolean();
            if (a.hasBest) {
                a.bidder = in.readLong(); a.price = in.readLong(); a.bdt = in.readLong();
                a.bextra = readStr(in);
            }
            return a;
        }

        private static void writeLng(Long v, DataOutputView out) throws IOException {
            out.writeBoolean(v != null);
            if (v != null) out.writeLong(v);
        }

        private static Long readLng(DataInputView in) throws IOException {
            return in.readBoolean() ? in.readLong() : null;
        }

        private static void writeStr(byte[] b, DataOutputView out) throws IOException {
            if (b == null) {
                out.writeInt(-1);
                return;
            }
            out.writeInt(b.length);
            out.write(b);
        }

        private static byte[] readStr(DataInputView in) throws IOException {
            int n = in.readInt();
            if (n < 0) return null;
            byte[] b = new byte[n];
            in.readFully(b);
            return b;
        }
    }
}
