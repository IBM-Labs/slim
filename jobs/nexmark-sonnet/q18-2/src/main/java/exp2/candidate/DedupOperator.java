// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.table.data.RowData;

import java.io.IOException;

/**
 * Last bid per (bidder, auction): emits a bid when its dateTime is >= the key's stored dateTime (a later arrival wins
 * ties). The upsert sink holds the row, so the state per key is only the winning dateTime (exact for any disorder, so
 * bounded_disorder needs no guard: nothing is evicted).
 */
final class DedupOperator extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData> {
    private transient Table[] tables;
    private transient int start;
    private transient OwnedState st;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        var ti = getRuntimeContext().getTaskInfo();
        var kgs = org.apache.flink.runtime.state.KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
            Plumbing.MAX_PARALLELISM, ti.getNumberOfParallelSubtasks(), ti.getIndexOfThisSubtask());
        start = kgs.getStartKeyGroup();
        tables = new Table[kgs.getNumberOfKeyGroups()];
        for (int i = 0; i < tables.length; i++) {
            tables[i] = new Table();
        }
        st = OwnedState.create(this, "last", new OwnedState.Codec() {
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                long dt = tables[kg - start].get(part, id);
                if (dt == Long.MIN_VALUE) {
                    return false;
                }
                out.writeLong(dt);
                return true;
            }

            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                tables[kg - start].put(part, id, in.readLong());
            }
        });
    }

    @Override
    public void processElement(StreamRecord<RowData> r) {
        RowData b = r.getValue();
        long bidder = b.getLong(Plumbing.B_BIDDER);
        long auction = b.getLong(Plumbing.B_AUCTION);
        long dt = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        if (tables[st.currentKeyGroup() - start].putIfNewer(bidder, auction, dt)) {
            st.changed(bidder, auction);
            output.collect(r);
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        st.snapshot();
    }

    /** Open-addressing (bidder, auction) -> dateTime; Long.MIN_VALUE marks an empty slot. */
    static final class Table {
        long[] t = new long[3 * 16384];
        int mask = 16383;
        int size;

        Table() {
            for (int i = 2; i < t.length; i += 3) {
                t[i] = Long.MIN_VALUE;
            }
        }

        static int hash(long a, long b) {
            long h = (a * 0x9E3779B97F4A7C15L) ^ (b * 0xC2B2AE3D27D4EB4FL);
            h ^= h >>> 32;
            return (int) h;
        }

        long get(long a, long b) {
            int i = hash(a, b) & mask;
            while (true) {
                int o = 3 * i;
                if (t[o + 2] == Long.MIN_VALUE) {
                    return Long.MIN_VALUE;
                }
                if (t[o] == a && t[o + 1] == b) {
                    return t[o + 2];
                }
                i = (i + 1) & mask;
            }
        }

        void put(long a, long b, long dt) {
            putIfNewer(a, b, dt);
        }

        /** Stores dt if the key is new or dt >= stored; returns whether it did. */
        boolean putIfNewer(long a, long b, long dt) {
            int i = hash(a, b) & mask;
            while (true) {
                int o = 3 * i;
                long cur = t[o + 2];
                if (cur == Long.MIN_VALUE) {
                    t[o] = a;
                    t[o + 1] = b;
                    t[o + 2] = dt;
                    if (++size * 2 > mask) {
                        grow();
                    }
                    return true;
                }
                if (t[o] == a && t[o + 1] == b) {
                    if (dt >= cur) {
                        t[o + 2] = dt;
                        return true;
                    }
                    return false;
                }
                i = (i + 1) & mask;
            }
        }

        private void grow() {
            long[] old = t;
            int n = (mask + 1) * 2;
            t = new long[3 * n];
            for (int i = 2; i < t.length; i += 3) {
                t[i] = Long.MIN_VALUE;
            }
            mask = n - 1;
            for (int o = 0; o < old.length; o += 3) {
                if (old[o + 2] != Long.MIN_VALUE) {
                    int i = hash(old[o], old[o + 1]) & mask;
                    while (t[3 * i + 2] != Long.MIN_VALUE) {
                        i = (i + 1) & mask;
                    }
                    t[3 * i] = old[o];
                    t[3 * i + 1] = old[o + 1];
                    t[3 * i + 2] = old[o + 2];
                }
            }
        }
    }
}
