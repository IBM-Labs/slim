// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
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
import java.util.Arrays;
import java.util.Map;

/**
 * Nexmark q18 (see q18.sql): the last bid per (bidder, auction), an upsert keyed by (bidder, auction).
 *
 * <p>Plan: source -> {@link PreDedup} (chained: keeps bids only, coalesces each (bidder, auction) of a batch to its
 * right-biased max by rowtime, flushes on a record count, before every checkpoint barrier and at end of input; no
 * state) -> keyBy(bidder, auction) -> {@link Dedup} (heap table per key group of (bidder, auction) -> kept rowtime,
 * checkpointed through {@link OwnedState}; emits a bid iff its rowtime >= the kept one). The bid row is OUT's layout.
 */
public final class Q18Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), new TimestampType(3), Plumbing.varchar()});

    /** Upsert key of OUT (a method, not a static array: no static mutable fields). */
    static String[] key() {
        return new String[] {"bidder", "auction"};
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> bids = events
            .transform("pre-dedup", InternalTypeInfo.of(OUT), new PreDedup());
        DataStream<RowData> rows = bids
            .keyBy(new BidKey())
            .transform("dedup-last", InternalTypeInfo.of(OUT), new Dedup());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** Origin of the checkpointed rowtimes (zigzag varints of t - T0, wrapping: exact for every long). */
    static final long T0 = 1_793_577_600_000L;

    /**
     * A pure function of the auction id predicting a bid's rowtime (Nexmark's auction clock at 1,500 auctions/s per
     * generator split of 1.5 M auctions): the checkpoint stores t - pred(auction), exact for every value (wrapping),
     * short when the prediction holds.
     */
    static long pred(long auction) {
        return T0 + Math.floorMod(auction - 1001, 1_500_000L) * 2 / 3;
    }

    static void writeVar(DataOutputView out, long d) throws IOException {
        long v = (d << 1) ^ (d >> 63);
        while ((v & ~0x7FL) != 0) {
            out.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.writeByte((int) v);
    }

    static long readVar(DataInputView in) throws IOException {
        long v = 0;
        for (int shift = 0; ; shift += 7) {
            int b = in.readUnsignedByte();
            v |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                break;
            }
        }
        return (v >>> 1) ^ -(v & 1);
    }

    /** Kept rowtime of a bid: null dateTime sorts last (Long.MIN_VALUE). */
    static long rowtime(RowData b) {
        return b.isNullAt(5) ? Long.MIN_VALUE : b.getTimestamp(5, 3).getMillisecond();
    }

    static long mix(long bidder, long auction) {
        long h = bidder * 0x9E3779B97F4A7C15L + auction;
        h ^= h >>> 32;
        h *= 0xD6E8FEB86659FD93L;
        return h ^ (h >>> 29);
    }

    /** Pure function of (bidder, auction): Long has a deterministic hashCode. */
    static final class BidKey implements KeySelector<RowData, Long> {
        @Override
        public Long getKey(RowData b) {
            return b.getLong(1) * 1_000_000_007L + b.getLong(0);
        }
    }

    /**
     * Coalesces bids per (bidder, auction) before the shuffle. Holds only rows not yet emitted: no state. It keeps a
     * reference to the source's bid row: both sources decode every event into a fresh row.
     */
    static final class PreDedup extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<RowData, RowData>, BoundedOneInput {
        private static final int CAP = 1 << 16;
        private static final int MAX = 32768;
        private transient long[] kb, ka, kt;
        private transient int[] slot;   // table slot -> index into rows+1 (0 = empty)
        private transient RowData[] rows;
        private transient int[] used;   // table slots in use
        private transient int n;
        private transient StreamRecord<RowData> out;

        @Override
        public void open() throws Exception {
            super.open();
            kb = new long[CAP];
            ka = new long[CAP];
            kt = new long[CAP];
            slot = new int[CAP];
            rows = new RowData[MAX];
            used = new int[MAX];
            out = new StreamRecord<>(null);
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) throws Exception {
            RowData e = rec.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long bidder = b.getLong(1), auction = b.getLong(0), t = rowtime(b);
            int mask = CAP - 1;
            int i = (int) mix(bidder, auction) & mask;
            while (slot[i] != 0) {
                if (kb[i] == bidder && ka[i] == auction) {
                    if (t >= kt[i]) {
                        kt[i] = t;
                        rows[slot[i] - 1] = b;
                    }
                    return;
                }
                i = (i + 1) & mask;
            }
            kb[i] = bidder;
            ka[i] = auction;
            kt[i] = t;
            used[n] = i;
            slot[i] = ++n;
            rows[n - 1] = b;
            if (n == MAX) {
                flush();
            }
        }

        private void flush() {
            for (int j = 0; j < n; j++) {
                int s = used[j];
                output.collect(out.replace(rows[slot[s] - 1]));
                rows[slot[s] - 1] = null;
                slot[s] = 0;
            }
            n = 0;
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            flush();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void endInput() {
            flush();
        }
    }

    /** Keyed by (bidder, auction): per key group an open-addressing table (bidder, auction) -> kept rowtime. */
    static final class Dedup extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<RowData, RowData> {
        private transient Table[] tables;
        private transient int start;
        /** Keys with bidder in [0, 2^31) and auction in [0, 2^32): (0, bidder << 32 | auction). */
        private transient OwnedState st;
        /** All other keys: (bidder, auction). */
        private transient OwnedState wide;

        /**
         * Open-addressing table, interleaved: slot i holds bidder, auction, rowtime at e[3i..3i+2] (one cache line
         * per probe). Empty slots have bidder == EMPTY; the (rare) keys whose bidder is EMPTY live in {@code odd}.
         */
        static final class Table {
            static final long EMPTY = Long.MIN_VALUE;
            long[] e = newSlots(1 << 19);
            int cap = 1 << 19, size;
            java.util.HashMap<Long, Long> odd;

            static long[] newSlots(int cap) {
                long[] x = new long[cap * 3];
                for (int i = 0; i < x.length; i += 3) {
                    x[i] = EMPTY;
                }
                return x;
            }

            /** Index into e of the key's slot, or ~index of the empty slot where it goes. bidder != EMPTY. */
            int find(long bidder, long auction) {
                int mask = cap - 1;
                int i = (int) mix(bidder, auction) & mask;
                long[] x = e;
                while (true) {
                    int j = i * 3;
                    long b = x[j];
                    if (b == EMPTY) {
                        return ~j;
                    }
                    if (b == bidder && x[j + 1] == auction) {
                        return j;
                    }
                    i = (i + 1) & mask;
                }
            }

            void insertAt(int j, long bidder, long auction, long t0) {
                e[j] = bidder;
                e[j + 1] = auction;
                e[j + 2] = t0;
                if (++size * 4 > cap * 3) {
                    grow();
                }
            }

            /** Kept rowtime, or null when the key is absent. */
            Long get(long bidder, long auction) {
                if (bidder == EMPTY) {
                    return odd == null ? null : odd.get(auction);
                }
                int j = find(bidder, auction);
                return j >= 0 ? e[j + 2] : null;
            }

            void put(long bidder, long auction, long t0) {
                if (bidder == EMPTY) {
                    if (odd == null) {
                        odd = new java.util.HashMap<>();
                    }
                    odd.put(auction, t0);
                    return;
                }
                int j = find(bidder, auction);
                if (j >= 0) {
                    e[j + 2] = t0;
                } else {
                    insertAt(~j, bidder, auction, t0);
                }
            }

            private void grow() {
                long[] o = e;
                cap *= 2;
                long[] x = newSlots(cap);
                int mask = cap - 1;
                for (int k = 0; k < o.length; k += 3) {
                    if (o[k] != EMPTY) {
                        int i = (int) mix(o[k], o[k + 1]) & mask;
                        while (x[i * 3] != EMPTY) {
                            i = (i + 1) & mask;
                        }
                        x[i * 3] = o[k];
                        x[i * 3 + 1] = o[k + 1];
                        x[i * 3 + 2] = o[k + 2];
                    }
                }
                e = x;
            }
        }

        @Override
        public void initializeState(StateInitializationContext context) throws Exception {
            super.initializeState(context);
            KeyGroupRange range = org.apache.flink.runtime.state.KeyGroupRangeAssignment
                .computeKeyGroupRangeForOperatorIndex(
                    getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            start = range.getStartKeyGroup();
            tables = new Table[range.getNumberOfKeyGroups()];
            for (int i = 0; i < tables.length; i++) {
                tables[i] = new Table();
            }
            st = OwnedState.create(this, "kept", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    long bidder = id >>> 32, auction = id & 0xFFFFFFFFL;
                    Long t = tables[kg - start].get(bidder, auction);
                    if (t == null) {
                        return false;
                    }
                    writeVar(out, t - pred(auction));
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    long auction = id & 0xFFFFFFFFL;
                    tables[kg - start].put(id >>> 32, auction, readVar(in) + pred(auction));
                }
            });
            wide = OwnedState.create(this, "wide", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    Long t = tables[kg - start].get(part, id);
                    if (t == null) {
                        return false;
                    }
                    writeVar(out, t - T0);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    tables[kg - start].put(part, id, readVar(in) + T0);
                }
            });
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) throws Exception {
            RowData b = rec.getValue();
            long bidder = b.getLong(1), auction = b.getLong(0), t = rowtime(b);
            Table tb = tables[st.currentKeyGroup() - start];
            if (bidder == Table.EMPTY) {
                Long k = tb.get(bidder, auction);
                if (k != null && t < k) {
                    return;
                }
                tb.put(bidder, auction, t);
            } else {
                int j = tb.find(bidder, auction);
                if (j >= 0) {
                    if (t < tb.e[j + 2]) {
                        return;
                    }
                    tb.e[j + 2] = t;
                } else {
                    tb.insertAt(~j, bidder, auction, t);
                }
            }
            if ((bidder >>> 31) == 0 && (auction >>> 32) == 0) {
                st.changed(0, (bidder << 32) | auction);
            } else {
                wide.changed(bidder, auction);
            }
            output.collect(rec);
        }

        @Override
        public void snapshotState(StateSnapshotContext context) throws Exception {
            super.snapshotState(context);
            st.snapshot();
            wide.snapshot();
        }
    }
}
