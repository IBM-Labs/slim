// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.java.functions.KeySelector;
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

import java.util.Arrays;
import java.util.Map;

/**
 * Nexmark q18 (see q18.sql): the last bid per (bidder, auction), an upsert keyed by (bidder, auction).
 *
 * <p>Plan: source -> {@link PreDedup} (chained: keeps bids only, coalesces each (bidder, auction) of a batch to its
 * right-biased max by rowtime, flushes on a record count, before every checkpoint barrier and at end of input; no
 * state) -> keyBy(bidder, auction) -> {@link Dedup} (Flink-managed keyed MapState per Flink key: bidder -> kept
 * rowtime of the pair; emits a bid iff its rowtime >= the kept one). The bid row is OUT's layout.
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

    /**
     * Keyed by (bidder, auction): per Flink key a MapState bidder -> kept rowtime. Several pairs may share a Flink key
     * (BidKey wraps); for a fixed Flink key bidder * 1_000_000_007 + auction the bidder fixes the auction, so one map
     * entry is exactly one (bidder, auction) pair.
     */
    static final class Dedup extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<RowData, RowData> {
        private transient MapState<Long, Long> kept;

        @Override
        public void open() throws Exception {
            super.open();
            // keyed state from the runtime context only here: Flink sets its keyed state store after initializeState
            kept = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("kept", LongSerializer.INSTANCE, LongSerializer.INSTANCE));
        }

        @Override
        public void processElement(StreamRecord<RowData> rec) throws Exception {
            RowData b = rec.getValue();
            long bidder = b.getLong(1), t = rowtime(b);
            Long k = kept.get(bidder);
            if (k != null && t < k) {
                return;
            }
            kept.put(bidder, t);
            output.collect(rec);
        }
    }
}
