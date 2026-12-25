// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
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
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.binary.NestedRowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * Nexmark q20 (bids joined with their auction, for auctions in category 10), see q20.sql.
 *
 * <p>Stage 3 summary per auction id: the one category-10 auction row (under {@code auction_unique}) and the bids
 * that arrived before it; bids arriving after it are emitted at once and never stored. Plan:
 * <ol>
 *   <li>{@link PreFilter}, chained to the source and stateless: drops persons; projects non-category-10
 *       auctions to (id, category). It drops no bid: a bid's fate depends on its auction, and that is decided only
 *       after the auction_unique guard downstream has admitted the auction.
 *   <li>{@link Join}, keyed by {@code auctionId >> 6} so one 64-id bitmap page lives in one key group: the
 *       seen/category-10 bitmap pages (guard of auction_unique) and the pending bids on the heap through
 *       {@link OwnedState}; category-10 auction rows in managed MapState with a direct-mapped heap cache.
 * </ol>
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

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<RowData> rows = Plumbing.events(env, a)
            .flatMap(new PreFilter())
            .returns(InternalTypeInfo.of(Plumbing.EVENT_TYPE_ROW))
            .name("prefilter")
            .keyBy(Q20Job::page)
            .transform("join", InternalTypeInfo.of(OUT), new Join());

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    static long auctionId(RowData e) {
        return e.getInt(Plumbing.EVENT_TYPE) == Plumbing.AUCTION
            ? e.getRow(Plumbing.AUCTION_ROW, 10).getLong(Plumbing.A_ID)
            : e.getRow(Plumbing.BID_ROW, 7).getLong(Plumbing.B_AUCTION);
    }

    static Long page(RowData e) {
        return auctionId(e) >> 6;
    }

    /**
     * Before the shuffle: drops persons and projects non-category-10 auctions to (id, category). It keeps no
     * state and forwards every bid and every auction, so the auction_unique guard downstream sees each record
     * before anything acts on it.
     */
    static final class PreFilter extends RichFlatMapFunction<RowData, RowData> {
        private transient GenericRowData ev;
        private transient GenericRowData au;

        @Override
        public void flatMap(RowData e, Collector<RowData> out) {
            int t = e.getInt(Plumbing.EVENT_TYPE);
            if (t == Plumbing.BID) {
                out.collect(e);
            } else if (t == Plumbing.AUCTION) {
                RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                long cat = a.getLong(Plumbing.A_CATEGORY);
                if (cat == 10) {
                    out.collect(e);
                    return;
                }
                if (ev == null) {
                    ev = new GenericRowData(4);
                    au = new GenericRowData(10);
                    ev.setField(Plumbing.EVENT_TYPE, Plumbing.AUCTION);
                    ev.setField(Plumbing.AUCTION_ROW, au);
                }
                au.setField(Plumbing.A_ID, a.getLong(Plumbing.A_ID));
                au.setField(Plumbing.A_CATEGORY, cat);
                out.collect(ev);   // serialized at once by the keyBy edge
            }
        }
    }

    /** Open-addressing table page -> (seen mask, category-10 mask). */
    static final class Pages {
        private static final long EMPTY = Long.MIN_VALUE;
        long[] keys;
        long[] seen;
        long[] cat;
        int size;

        Pages() {
            alloc(1 << 12);
        }

        private void alloc(int n) {
            keys = new long[n];
            Arrays.fill(keys, EMPTY);
            seen = new long[n];
            cat = new long[n];
            size = 0;
        }

        int find(long k) {
            int m = keys.length - 1;
            int i = (int) (mix(k) & m);
            while (true) {
                long x = keys[i];
                if (x == k) {
                    return i;
                }
                if (x == EMPTY) {
                    return -1;
                }
                i = (i + 1) & m;
            }
        }

        int insert(long k) {
            if ((size + 1) * 2 > keys.length) {
                long[] ok = keys, os = seen, oc = cat;
                alloc(ok.length * 2);
                for (int j = 0; j < ok.length; j++) {
                    if (ok[j] != EMPTY) {
                        int p = insert(ok[j]);
                        seen[p] = os[j];
                        cat[p] = oc[j];
                    }
                }
            }
            int m = keys.length - 1;
            int i = (int) (mix(k) & m);
            while (true) {
                long x = keys[i];
                if (x == k) {
                    return i;
                }
                if (x == EMPTY) {
                    keys[i] = k;
                    size++;
                    return i;
                }
                i = (i + 1) & m;
            }
        }

        private static long mix(long k) {
            k *= 0x9E3779B97F4A7C15L;
            return k ^ (k >>> 29);
        }
    }

    /** Keyed by auction id >> 6. */
    static final class Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData> {
        private static final long PART_PAGE = 1, PART_PENDING = 2;
        private static final int CACHE_BITS = 16;
        private static final int CACHE_MASK = (1 << CACHE_BITS) - 1;

        private transient Pages pages;
        private transient HashMap<Long, ArrayList<RowData>> pending;
        private transient MapState<Long, RowData> auctions;
        private transient long[] cacheIds;
        private transient RowData[] cacheRows;
        private transient RowDataSerializer bidSer;
        private transient GenericRowData out;
        private transient StreamRecord<RowData> outRec;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            pages = new Pages();
            pending = new HashMap<>();
            cacheIds = new long[1 << CACHE_BITS];
            cacheRows = new RowData[1 << CACHE_BITS];
            bidSer = new RowDataSerializer(Plumbing.BID_TYPE);
            out = new GenericRowData(16);
            outRec = new StreamRecord<>(out);
            auctions = getKeyedStateStore().getMapState(new MapStateDescriptor<>("auction", Types.LONG,
                InternalTypeInfo.of(Plumbing.AUCTION_TYPE)));
            st = OwnedState.create(this, "join", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                    if (part == PART_PAGE) {
                        int i = pages.find(id);
                        if (i < 0) {
                            return false;
                        }
                        o.writeLong(pages.seen[i]);
                        o.writeLong(pages.cat[i]);
                        return true;
                    }
                    ArrayList<RowData> l = pending.get(id);
                    if (l == null) {
                        return false;
                    }
                    o.writeInt(l.size());
                    for (RowData b : l) {
                        bidSer.serialize(b, o);
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == PART_PAGE) {
                        int i = pages.insert(id);
                        pages.seen[i] = in.readLong();
                        pages.cat[i] = in.readLong();
                        return;
                    }
                    int n = in.readInt();
                    ArrayList<RowData> l = new ArrayList<>(n);
                    for (int j = 0; j < n; j++) {
                        l.add(bidSer.deserialize(in));
                    }
                    pending.put(id, l);
                }
            });
        }

        @Override
        public void processElement(StreamRecord<RowData> r) throws Exception {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) == Plumbing.AUCTION) {
                RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                long id = a.getLong(Plumbing.A_ID);
                long page = id >> 6;
                long bit = 1L << (id & 63);
                int i = pages.insert(page);
                if ((pages.seen[i] & bit) != 0) {
                    throw new IllegalStateException("guard: auction_unique: auction id " + id + " seen twice");
                }
                pages.seen[i] |= bit;
                boolean cat10 = a.getLong(Plumbing.A_CATEGORY) == 10;
                RowData row = null;
                if (cat10) {
                    pages.cat[i] |= bit;
                    row = copy(a, Plumbing.AUCTION_TYPE);
                    auctions.put(id, row);
                    int c = (int) (id & CACHE_MASK);
                    cacheIds[c] = id;
                    cacheRows[c] = row;
                }
                st.changed(PART_PAGE, page);
                ArrayList<RowData> l = pending.remove(id);
                if (l != null) {
                    st.changed(PART_PENDING, id);
                    if (cat10) {
                        for (RowData b : l) {
                            emit(b, row);
                        }
                    }
                }
            } else {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                long id = b.getLong(Plumbing.B_AUCTION);
                long bit = 1L << (id & 63);
                int i = pages.find(id >> 6);
                if (i >= 0 && (pages.seen[i] & bit) != 0) {
                    if ((pages.cat[i] & bit) != 0) {
                        emit(b, auction(id));
                    }
                    return;
                }
                pending.computeIfAbsent(id, k -> new ArrayList<>(2)).add(copy(b, Plumbing.BID_TYPE));
                st.changed(PART_PENDING, id);
            }
        }

        /** Detached copy: a byte copy for rows read from the network, the generic copy otherwise. */
        private static RowData copy(RowData r, RowType t) {
            if (r instanceof NestedRowData n) {
                return n.copy();
            }
            if (r instanceof BinaryRowData b) {
                return b.copy();
            }
            return Rows.copy(r, t);
        }

        private RowData auction(long id) throws Exception {
            int c = (int) (id & CACHE_MASK);
            if (cacheIds[c] == id && cacheRows[c] != null) {
                return cacheRows[c];
            }
            RowData a = auctions.get(id);
            if (a == null) {
                throw new IllegalStateException("auction " + id + " marked category 10 but has no row");
            }
            cacheIds[c] = id;
            cacheRows[c] = a;
            return a;
        }

        private void emit(RowData b, RowData a) {
            GenericRowData o = out;
            o.setField(0, b.getLong(Plumbing.B_AUCTION));
            o.setField(1, b.getLong(Plumbing.B_BIDDER));
            o.setField(2, b.getLong(Plumbing.B_PRICE));
            o.setField(3, b.getString(Plumbing.B_CHANNEL));
            o.setField(4, b.getString(Plumbing.B_URL));
            o.setField(5, b.getTimestamp(Plumbing.B_DATE_TIME, 3));
            o.setField(6, b.getString(Plumbing.B_EXTRA));
            o.setField(7, a.getString(Plumbing.A_ITEM_NAME));
            o.setField(8, a.getString(Plumbing.A_DESCRIPTION));
            o.setField(9, a.getLong(Plumbing.A_INITIAL_BID));
            o.setField(10, a.getLong(Plumbing.A_RESERVE));
            o.setField(11, a.getTimestamp(Plumbing.A_DATE_TIME, 3));
            o.setField(12, a.getTimestamp(Plumbing.A_EXPIRES, 3));
            o.setField(13, a.getLong(Plumbing.A_SELLER));
            o.setField(14, a.getLong(Plumbing.A_CATEGORY));
            o.setField(15, a.getString(Plumbing.A_EXTRA));
            output.collect(outRec);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }
}
