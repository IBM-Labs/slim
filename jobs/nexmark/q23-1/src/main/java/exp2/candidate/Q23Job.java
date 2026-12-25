// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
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
import org.apache.flink.table.types.logical.VarBinaryType;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Map;

/**
 * Nexmark q23 (bids joined with their bidder and with the auctions that bidder sells), see q23.sql.
 *
 * <p>Stage 3/4 design: one keyed operator on bidder = person.id = auction.seller. Before the shuffle, a map chained
 * to the source projects each event to the fields the output reads (key fields, which equal the operator key, and
 * the bid's auction and dateTime, the person's dateTime and the auction's id are dropped). Per key, Flink-managed
 * state holds the person slot (ValueState), the bids (ListState) and the auctions (ListState); the bid-person
 * intermediate of the stock plan is never stored. The person slot is the guard of {@code unique_person}.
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

    /** Projected bid: price, channel, url, extra. */
    static final RowType BID = Plumbing.row(new String[] {"price", "channel", "url", "extra"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar()});
    /** Projected person: name, emailAddress, creditCard, city, state, extra. */
    static final RowType PERSON = Plumbing.row(new String[] {"name", "email", "cc", "city", "state", "extra"},
        new LogicalType[] {Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(),
            Plumbing.varchar(), Plumbing.varchar()});
    /** Projected auction: itemName, description, initialBid, reserve, dateTime, expires, category, extra. */
    static final RowType AUCTION = Plumbing.row(
        new String[] {"itemName", "description", "initialBid", "reserve", "dateTime", "expires", "category", "extra"},
        new LogicalType[] {Plumbing.varchar(), Plumbing.varchar(), new BigIntType(), new BigIntType(),
            new TimestampType(3), new TimestampType(3), new BigIntType(), Plumbing.varchar()});
    /**
     * Shuffle record: tag (0 person, 1 auction, 3 chunk of bids), key, and the projected row of that side; a chunk is
     * a count and that many bids of the key in {@link Coalesce}'s encoding.
     */
    static final RowType MSG = Plumbing.row(new String[] {"tag", "key", "p", "a", "b", "c"},
        new LogicalType[] {new IntType(), new BigIntType(), PERSON, AUCTION, BID, new VarBinaryType(VarBinaryType.MAX_LENGTH)});
    static final int CHUNK = 3;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<RowData> rows = Plumbing.events(env, a)
            .transform("project", InternalTypeInfo.of(MSG), new Coalesce())
            .keyBy((KeySelector<RowData, Long>) m -> m.getLong(1))
            .transform("join", InternalTypeInfo.of(OUT), new Triples());

        Plumbing.sink(rows, OUT, new String[0], a);
        env.execute(a.get("job-name"));
    }

    private static StringData s(RowData r, int i) {
        return r.isNullAt(i) ? null : BinaryStringData.fromBytes(r.getString(i).toBytes());
    }

    private static TimestampData ts(RowData r, int i) {
        if (r.isNullAt(i)) {
            return null;
        }
        TimestampData t = r.getTimestamp(i, 3);
        return TimestampData.fromEpochMillis(t.getMillisecond(), t.getNanoOfMillisecond());
    }

    private static Long l(RowData r, int i) {
        return r.isNullAt(i) ? null : r.getLong(i);
    }

    /** Projection to the fields of the Stage-3 summary (copies: the source may reuse its objects). */
    static RowData project(RowData e) {
        GenericRowData m = new GenericRowData(6);
        int t = e.getInt(Plumbing.EVENT_TYPE);
        m.setField(0, t);
        switch (t) {
            case Plumbing.PERSON: {
                RowData p = e.getRow(Plumbing.PERSON_ROW, 8);
                m.setField(1, p.getLong(Plumbing.P_ID));
                m.setField(2, GenericRowData.of(s(p, Plumbing.P_NAME), s(p, Plumbing.P_EMAIL),
                    s(p, Plumbing.P_CREDIT_CARD), s(p, Plumbing.P_CITY), s(p, Plumbing.P_STATE), s(p, Plumbing.P_EXTRA)));
                break;
            }
            case Plumbing.AUCTION: {
                RowData x = e.getRow(Plumbing.AUCTION_ROW, 10);
                m.setField(1, x.getLong(Plumbing.A_SELLER));
                m.setField(3, GenericRowData.of(s(x, Plumbing.A_ITEM_NAME), s(x, Plumbing.A_DESCRIPTION),
                    l(x, Plumbing.A_INITIAL_BID), l(x, Plumbing.A_RESERVE), ts(x, Plumbing.A_DATE_TIME),
                    ts(x, Plumbing.A_EXPIRES), l(x, Plumbing.A_CATEGORY), s(x, Plumbing.A_EXTRA)));
                break;
            }
            default: {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                m.setField(1, b.getLong(Plumbing.B_BIDDER));
                m.setField(4, GenericRowData.of(l(b, Plumbing.B_PRICE), s(b, Plumbing.B_CHANNEL), s(b, Plumbing.B_URL),
                    s(b, Plumbing.B_EXTRA)));
            }
        }
        return m;
    }

    /** Detached copies of the projected rows (the network deserializer reuses its buffers under object reuse). */
    static GenericRowData copyPerson(RowData p) {
        return GenericRowData.of(s(p, 0), s(p, 1), s(p, 2), s(p, 3), s(p, 4), s(p, 5));
    }

    static GenericRowData copyAuction(RowData x) {
        return GenericRowData.of(s(x, 0), s(x, 1), l(x, 2), l(x, 3), ts(x, 4), ts(x, 5), l(x, 6), s(x, 7));
    }

    static GenericRowData copyBid(RowData b) {
        return GenericRowData.of(l(b, 0), s(b, 1), s(b, 2), s(b, 3));
    }

    /**
     * Chained to the source: projects persons and auctions, and coalesces the bids of a bidder into chunks (a
     * direct-mapped table of 4096 pending chunks, flushed when a slot is taken by another bidder, at 128 bids,
     * before a checkpoint barrier and at end of input; the join has no timers, so watermarks need no flush), so the hot bidder's bids cross the shuffle and
     * enter state as one record. Holds nothing across a checkpoint, so it has no state.
     */
    static final class Coalesce extends AbstractStreamOperator<RowData>
            implements OneInputStreamOperator<RowData, RowData>, BoundedOneInput {
        static final int SLOTS = 4096, MAX = 128;
        private transient long[] keys;
        private transient int[] counts;
        private transient DataOutputSerializer[] bufs;
        private transient DataOutputSerializer head;
        private transient StreamRecord<RowData> rec;

        @Override
        public void open() throws Exception {
            super.open();
            keys = new long[SLOTS];
            counts = new int[SLOTS];
            bufs = new DataOutputSerializer[SLOTS];
            for (int i = 0; i < SLOTS; i++) {
                bufs[i] = new DataOutputSerializer(256);
            }
            head = new DataOutputSerializer(16);
            rec = new StreamRecord<>(null);
        }

        @Override
        public void processElement(StreamRecord<RowData> sr) throws Exception {
            RowData e = sr.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                output.collect(rec.replace(project(e)));
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long key = b.getLong(Plumbing.B_BIDDER);
            long h = key * 0x9E3779B97F4A7C15L;
            int i = (int) (h >>> 52);
            if (counts[i] > 0 && keys[i] != key) {
                flush(i);
            }
            keys[i] = key;
            DataOutputSerializer o = bufs[i];
            boolean pn = b.isNullAt(Plumbing.B_PRICE);
            o.writeByte(pn ? 1 : 0);
            Packed.writeString(o, b.isNullAt(Plumbing.B_CHANNEL) ? null : b.getString(Plumbing.B_CHANNEL));
            Packed.writeString(o, b.isNullAt(Plumbing.B_URL) ? null : b.getString(Plumbing.B_URL));
            if (!pn) {
                Packed.writeLong(o, b.getLong(Plumbing.B_PRICE));
            }
            Packed.writeString(o, b.isNullAt(Plumbing.B_EXTRA) ? null : b.getString(Plumbing.B_EXTRA));
            if (++counts[i] >= MAX) {
                flush(i);
            }
        }

        private void flush(int i) throws IOException {
            head.clear();
            Packed.writeVar(head, counts[i]);
            byte[] c = new byte[head.length() + bufs[i].length()];
            System.arraycopy(head.getSharedBuffer(), 0, c, 0, head.length());
            System.arraycopy(bufs[i].getSharedBuffer(), 0, c, head.length(), bufs[i].length());
            GenericRowData m = new GenericRowData(6);
            m.setField(0, CHUNK);
            m.setField(1, keys[i]);
            m.setField(5, c);
            output.collect(rec.replace(m));
            counts[i] = 0;
            bufs[i].clear();
        }

        private void flushAll() throws IOException {
            for (int i = 0; i < SLOTS; i++) {
                if (counts[i] > 0) {
                    flush(i);
                }
            }
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            flushAll();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void endInput() throws Exception {
            flushAll();
        }
    }

    /**
     * Keyed by person id: person slot, bids and auctions of the key in managed state, and per key a byte of flags on
     * the heap (person present, has bids, has auctions), checkpointed through OwnedState, so that the common path (a
     * bid whose bidder has not appeared yet) is one list append with no state read.
     */
    static final class Triples extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData> {
        static final byte F = 1, P = 2, B = 4, A = 8;   // F: entry exists (non-zero)
        private transient ValueState<RowData> person;
        private transient ListState<byte[]> bids;
        private transient ListState<byte[]> auctions;
        private transient DataOutputSerializer enc;
        private transient DataInputDeserializer dec;
        private transient ArrayList<RowData> bl;
        private transient ArrayList<RowData> buf;
        private transient LongByteMap[] flags;
        private transient int start;
        private transient OwnedState st;
        private transient StreamRecord<RowData> rec;

        @Override
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            KeyGroupRange range = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
                getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            start = range.getStartKeyGroup();
            flags = new LongByteMap[range.getNumberOfKeyGroups()];
            for (int i = 0; i < flags.length; i++) {
                flags[i] = new LongByteMap(1 << 12);
            }
            buf = new ArrayList<>();
            rec = new StreamRecord<>(null);
            st = OwnedState.create(this, "flags", new OwnedState.Codec() {
                @Override
                public boolean write(int keyGroup, long part, long id, DataOutputView out) throws IOException {
                    byte f = flags[keyGroup - start].get(id);
                    if (f == 0) {
                        return false;
                    }
                    out.writeByte(f);
                    return true;
                }

                @Override
                public void read(int keyGroup, long part, long id, DataInputView in) throws IOException {
                    flags[keyGroup - start].put(id, in.readByte());
                }
            });
        }

        @Override
        public void open() throws Exception {
            super.open();
            person = getRuntimeContext().getState(new ValueStateDescriptor<>("person", InternalTypeInfo.of(PERSON)));
            bids = getRuntimeContext().getListState(
                new ListStateDescriptor<>("bids", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
            auctions = getRuntimeContext().getListState(
                new ListStateDescriptor<>("auctions", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
            enc = new DataOutputSerializer(1024);
            dec = new DataInputDeserializer();
            bl = new ArrayList<>();
        }

        @Override
        public void snapshotState(StateSnapshotContext context) throws Exception {
            super.snapshotState(context);
            st.snapshot();
        }

        private void emit(RowData r) {
            output.collect(rec.replace(r));
        }

        @Override
        public void processElement(StreamRecord<RowData> sr) throws Exception {
            RowData m = sr.getValue();
            long key = m.getLong(1);
            LongByteMap fm = flags[st.currentKeyGroup() - start];
            byte f = fm.get(key);
            switch (m.getInt(0)) {
                case Plumbing.PERSON: {
                    if ((f & P) != 0) {
                        throw new IllegalStateException("guard: unique_person: person id " + key + " seen twice");
                    }
                    RowData p = copyPerson(m.getRow(2, 6));
                    person.update(p);
                    fm.put(key, (byte) (f | F | P));
                    st.changed(key);
                    if ((f & A) == 0 || (f & B) == 0) {
                        break;
                    }
                    buf.clear();
                    for (byte[] a : auctions.get()) {
                        buf.add(decodeAuction(a));
                    }
                    for (byte[] bb : bids.get()) {
                        bl.clear();
                        for (RowData b : decodeBids(bb, bl)) {
                            for (RowData a : buf) {
                                emit(triple(key, b, p, a));
                            }
                        }
                    }
                    break;
                }
                case Plumbing.AUCTION: {
                    RowData a = m.getRow(3, 8);
                    byte[] ab = encodeAuction(a);
                    auctions.add(ab);
                    if ((f & A) == 0) {
                        fm.put(key, (byte) (f | F | A));
                        st.changed(key);
                    }
                    if ((f & P) != 0 && (f & B) != 0) {
                        RowData p = person.value();
                        a = decodeAuction(ab);
                        for (byte[] bb : bids.get()) {
                            bl.clear();
                            for (RowData b : decodeBids(bb, bl)) {
                                emit(triple(key, b, p, a));
                            }
                        }
                    }
                    break;
                }
                default: {
                    // a chunk of bids: re-encoded with channel+url as one dictionary code, stored as one element
                    dec.setBuffer(m.getBinary(5));
                    int n = (int) Packed.readVar(dec);
                    enc.clear();
                    Packed.writeVar(enc, n);
                    for (int i = 0; i < n; i++) {
                        int fl = dec.readUnsignedByte();
                        StringData ch = Packed.readString(dec);
                        StringData url = Packed.readString(dec);
                        boolean coded = ch != null && url != null;
                        enc.writeByte(fl | (coded ? 2 : 0));
                        if (coded) {
                            Packed.writeVar(enc, st.code(ch.toString() + '\u0001' + url.toString()));
                        } else {
                            Packed.writeString(enc, ch);
                            Packed.writeString(enc, url);
                        }
                        if ((fl & 1) == 0) {
                            Packed.writeLong(enc, Packed.readLong(dec));
                        }
                        Packed.copyString(dec, enc);
                    }
                    byte[] stored = enc.getCopyOfBuffer();
                    bids.add(stored);
                    if ((f & B) == 0) {
                        fm.put(key, (byte) (f | F | B));
                        st.changed(key);
                    }
                    if ((f & P) != 0 && (f & A) != 0) {
                        RowData p = person.value();
                        bl.clear();
                        decodeBids(stored, bl);
                        for (byte[] ab : auctions.get()) {
                            RowData a = decodeAuction(ab);
                            for (RowData b : bl) {
                                emit(triple(key, b, p, a));
                            }
                        }
                    }
                }
            }
        }

        /** Decodes a stored chunk of bids into rows (fresh objects). */
        private ArrayList<RowData> decodeBids(byte[] x, ArrayList<RowData> into) throws IOException {
            dec.setBuffer(x);
            int n = (int) Packed.readVar(dec);
            for (int i = 0; i < n; i++) {
                into.add(readBid());
            }
            return into;
        }

        /** Bid: flags (1 price null, 2 channel+url as one dictionary code), [code | channel, url], [price], extra. */
        private void writeBid(RowData b) throws IOException {
            boolean pn = b.isNullAt(0);
            boolean coded = !b.isNullAt(1) && !b.isNullAt(2);
            enc.writeByte((pn ? 1 : 0) | (coded ? 2 : 0));
            if (coded) {
                Packed.writeVar(enc, st.code(b.getString(1).toString() + '\u0001' + b.getString(2).toString()));
            } else {
                Packed.writeString(enc, b.isNullAt(1) ? null : b.getString(1));
                Packed.writeString(enc, b.isNullAt(2) ? null : b.getString(2));
            }
            if (!pn) {
                Packed.writeLong(enc, b.getLong(0));
            }
            Packed.writeString(enc, b.isNullAt(3) ? null : b.getString(3));
        }

        private RowData readBid() throws IOException {
            int f = dec.readUnsignedByte();
            StringData ch, url;
            if ((f & 2) != 0) {
                String cu = st.string(Packed.readVar(dec));
                int i = cu.indexOf('\u0001');
                ch = StringData.fromString(cu.substring(0, i));
                url = StringData.fromString(cu.substring(i + 1));
            } else {
                ch = Packed.readString(dec);
                url = Packed.readString(dec);
            }
            Long price = (f & 1) != 0 ? null : Packed.readLong(dec);
            return GenericRowData.of(price, ch, url, Packed.readString(dec));
        }

        /** Auction: null flags of initialBid, reserve, dateTime, expires, category; then the fields. */
        private byte[] encodeAuction(RowData a) throws IOException {
            enc.clear();
            int f = 0;
            for (int i = 0; i < 5; i++) {
                if (a.isNullAt(i < 4 ? i + 2 : 6)) {
                    f |= 1 << i;
                }
            }
            enc.writeByte(f);
            Packed.writeString(enc, a.isNullAt(0) ? null : a.getString(0));
            Packed.writeString(enc, a.isNullAt(1) ? null : a.getString(1));
            if ((f & 1) == 0) {
                Packed.writeLong(enc, a.getLong(2));
            }
            if ((f & 2) == 0) {
                Packed.writeLong(enc, a.getLong(3));
            }
            long base = 0;
            if ((f & 4) == 0) {
                TimestampData t = a.getTimestamp(4, 3);
                base = t.getMillisecond();
                Packed.writeLong(enc, base);
                Packed.writeVar(enc, t.getNanoOfMillisecond());
            }
            if ((f & 8) == 0) {
                TimestampData t = a.getTimestamp(5, 3);
                Packed.writeLong(enc, t.getMillisecond() - base);
                Packed.writeVar(enc, t.getNanoOfMillisecond());
            }
            if ((f & 16) == 0) {
                Packed.writeLong(enc, a.getLong(6));
            }
            Packed.writeString(enc, a.isNullAt(7) ? null : a.getString(7));
            return enc.getCopyOfBuffer();
        }

        private RowData decodeAuction(byte[] x) throws IOException {
            dec.setBuffer(x);
            int f = dec.readUnsignedByte();
            StringData item = Packed.readString(dec);
            StringData desc = Packed.readString(dec);
            Long ib = (f & 1) != 0 ? null : Packed.readLong(dec);
            Long rs = (f & 2) != 0 ? null : Packed.readLong(dec);
            TimestampData dt = null, ex = null;
            long base = 0;
            if ((f & 4) == 0) {
                base = Packed.readLong(dec);
                dt = TimestampData.fromEpochMillis(base, (int) Packed.readVar(dec));
            }
            if ((f & 8) == 0) {
                long m = Packed.readLong(dec) + base;
                ex = TimestampData.fromEpochMillis(m, (int) Packed.readVar(dec));
            }
            Long cat = (f & 16) != 0 ? null : Packed.readLong(dec);
            return GenericRowData.of(item, desc, ib, rs, dt, ex, cat, Packed.readString(dec));
        }

        private static RowData triple(long key, RowData b, RowData p, RowData a) {
            return GenericRowData.of(
                key, l(b, 0), b.getString(1), b.getString(2), b.getString(3),
                key, p.getString(0), p.getString(1), p.getString(2), p.getString(3), p.getString(4), p.getString(5),
                a.getString(0), a.getString(1), l(a, 2), l(a, 3), a.getTimestamp(4, 3), a.getTimestamp(5, 3),
                key, l(a, 6), a.getString(7));
        }
    }
}
