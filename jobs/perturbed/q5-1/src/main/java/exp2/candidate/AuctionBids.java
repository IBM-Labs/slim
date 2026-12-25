// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.util.Arrays;

/**
 * Keyed by auction. Per key group, an open-addressing map (slice, auction) -> count (the
 * auction_bids summary, kept as slices). When the watermark passes a window's end, the window's 5
 * slices are summed and the local hot_items summary (max, auctions at max) is emitted; slices whose
 * last window has fired are freed. lastFired[kg] (the last window end fired for that key group) is
 * checkpointed with the key group so that a restore at another parallelism fires each window exactly
 * once per key group. A record whose windows have all fired is dropped, as Flink's windows do.
 */
final class AuctionBids extends AbstractStreamOperator<Tuple3<Long, Long, long[]>>
        implements OneInputStreamOperator<Tuple3<Long, Long, Integer>, Tuple3<Long, Long, long[]>> {
    static final long SLICE = PreAgg.SLICE;
    static final long SIZE = 10_000;
    private static final long FIRED_PART = Long.MIN_VALUE;

    private transient SliceMap[] maps;
    private transient long[] lastFired;
    private transient int start;
    private transient OwnedState st;
    private transient SliceMap tmp;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        org.apache.flink.runtime.state.KeyGroupRange r = org.apache.flink.runtime.state.KeyGroupRangeAssignment
            .computeKeyGroupRangeForOperatorIndex(Plumbing.MAX_PARALLELISM,
                getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        start = r.getStartKeyGroup();
        int n = r.getNumberOfKeyGroups();
        maps = new SliceMap[n];
        for (int i = 0; i < n; i++) {
            maps[i] = new SliceMap(256);
        }
        lastFired = new long[n];
        Arrays.fill(lastFired, Long.MIN_VALUE);
        tmp = new SliceMap(1024);
        st = OwnedState.create(this, "slices", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, org.apache.flink.core.memory.DataOutputView out)
                    throws java.io.IOException {
                if (part == FIRED_PART) {
                    out.writeLong(lastFired[kg - start]);
                    return true;
                }
                int c = maps[kg - start].get(part, id);
                if (c == 0) {
                    return false;
                }
                out.writeInt(c);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, org.apache.flink.core.memory.DataInputView in)
                    throws java.io.IOException {
                if (part == FIRED_PART) {
                    lastFired[kg - start] = in.readLong();
                } else {
                    maps[kg - start].add(part, id, in.readInt());
                }
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Tuple3<Long, Long, Integer>> r) throws Exception {
        Tuple3<Long, Long, Integer> t = r.getValue();
        long s = t.f1;
        int k = st.currentKeyGroup() - start;
        if (s + SIZE <= lastFired[k]) {
            return; // every window of this slice has fired: dropped, as Flink's windows drop it
        }
        long a = t.f0;
        maps[k].add(s, a, t.f2);
        st.changed(s, a);
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long wm = mark.getTimestamp();
        long upTo = wm == Long.MAX_VALUE ? Long.MAX_VALUE : Math.floorDiv(wm + 1, SLICE) * SLICE;
        long minFired = Long.MAX_VALUE;
        for (long f : lastFired) {
            minFired = Math.min(minFired, f);
        }
        if (upTo > minFired) {
            long lo = Long.MAX_VALUE, hi = Long.MIN_VALUE;
            for (SliceMap m : maps) {
                if (m.size == 0) {
                    continue;
                }
                for (int i = 0; i < m.cnt.length; i++) {
                    if (m.cnt[i] != 0) {
                        lo = Math.min(lo, m.sl[i]);
                        hi = Math.max(hi, m.sl[i]);
                    }
                }
            }
            if (lo != Long.MAX_VALUE) {
                long e = lo + SLICE;
                if (minFired != Long.MIN_VALUE) {
                    e = Math.max(e, minFired + SLICE);
                }
                long last = Math.min(upTo, hi + SIZE);
                for (; e <= last; e += SLICE) {
                    fire(e);
                }
            }
            for (int k = 0; k < lastFired.length; k++) {
                if (lastFired[k] < upTo) {
                    lastFired[k] = upTo;
                    st.changedIn(k + start, FIRED_PART, 0);
                    long[] dead = maps[k].removeUpTo(upTo == Long.MAX_VALUE ? Long.MAX_VALUE : upTo - SIZE);
                    for (long d : dead) {
                        st.dropPartIn(k + start, d);
                    }
                }
            }
        }
        super.processWatermark(mark);
    }

    private void fire(long end) {
        long ws = end - SIZE;
        tmp.clear();
        for (int k = 0; k < maps.length; k++) {
            SliceMap m = maps[k];
            if (lastFired[k] >= end || m.size == 0) {
                continue;
            }
            for (int i = 0; i < m.cnt.length; i++) {
                if (m.cnt[i] != 0 && m.sl[i] >= ws && m.sl[i] < end) {
                    tmp.add(0, m.au[i], m.cnt[i]);
                }
            }
        }
        if (tmp.size == 0) {
            return;
        }
        int max = 0, n = 0;
        for (int c : tmp.cnt) {
            if (c > max) {
                max = c;
                n = 1;
            } else if (c == max) {
                n++;
            }
        }
        long[] at = new long[n];
        int j = 0;
        for (int i = 0; i < tmp.cnt.length; i++) {
            if (tmp.cnt[i] == max) {
                at[j++] = tmp.au[i];
            }
        }
        output.collect(new StreamRecord<>(Tuple3.of(ws, (long) max, at)));
    }

    @Override
    public void snapshotState(StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        st.snapshot();
    }
}
