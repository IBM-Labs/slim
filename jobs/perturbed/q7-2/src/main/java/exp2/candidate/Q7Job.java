// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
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
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * Nexmark q7 (see q7.sql, stage1-4). Two operators:
 * <ol>
 *   <li>{@link PreAgg}, chained to the source: per window end, the local MAX of member prices, the member rows tied
 *       at it and the probe rows (t = window end) at or above it; everything else is dropped before the shuffle.
 *       Partials are flushed on every watermark, before every barrier and at end of input (no checkpointed state);
 *       the local max is kept across flushes as a filter (the global max is never below it).
 *   <li>{@link WindowMaxJoin}, all on one key (a bid's member and probe windows must meet in one operator for the
 *       guard to set aside a whole bid; only the few bids at or above a local max reach it): the Stage-3 summary (M, tied members, probes >= M) on the heap,
 *       checkpointed through OwnedState as entry (0, wend). Emitted and retired once the watermark reaches the
 *       window end. Guard bid_disorder: a candidate for a window end at or behind the watermark (already retired)
 *       stops the job.
 * </ol>
 */
public final class Q7Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3), Plumbing.varchar()});

    /** KEY of the skeleton ({}: append-only); a method, as a static array field is flagged by the code scan. */
    static String[] key() {
        return new String[0];
    }

    static final long W = 10_000L;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<Cand> cands = events
            .transform("q7-prefilter", TypeInformation.of(Cand.class), new PreAgg());
        DataStream<RowData> rows = cands
            .keyBy(new KeySelector<Cand, Long>() {
                @Override
                public Long getKey(Cand c) {
                    return 0L;
                }
            })
            .transform("q7-window-max-join", InternalTypeInfo.of(OUT), new WindowMaxJoin());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /**
     * A bid kept by the pre-filter, with both its roles: a member of window {@code wend} ({@code member}) and, when
     * t == wend - W, a probe of window {@code t} ({@code probe}). One record per bid, so that the guard sees both
     * roles of a bid at once and sets aside the whole bid or none of it.
     */
    public static final class Cand {
        public long wend;
        public boolean member;
        public boolean probe;
        public long auction;
        public long bidder;
        public long price;
        public long t;
        public String extra;

        public Cand() {}

        Cand(long wend, boolean member, boolean probe, long auction, long bidder, long price, long t, String extra) {
            this.wend = wend;
            this.member = member;
            this.probe = probe;
            this.auction = auction;
            this.bidder = bidder;
            this.price = price;
            this.t = t;
            this.extra = extra;
        }
    }

    /** Stage-3 summary of one window end: M (Long.MIN_VALUE = no member), members priced M, probes priced >= M. */
    static final class Win {
        final long wend;
        int kg;
        long m = Long.MIN_VALUE;
        final ArrayList<Cand> members = new ArrayList<>(2);
        final ArrayList<Cand> probes = new ArrayList<>(0);

        Win(long wend) {
            this.wend = wend;
        }

        void addMember(Cand c) {
            if (c.price > m) {
                m = c.price;
                members.clear();
                if (!probes.isEmpty()) {
                    probes.removeIf(x -> x.price < m);
                }
            }
            members.add(c);
        }

        void addProbe(Cand c) {
            probes.add(c);
        }
    }

    /**
     * Pre-filter chained to the source. The guard runs first, against this operator's watermark, before the bid
     * touches any state: a bid whose window (member or probe) is at or behind it is a bounded_disorder violation.
     * A bid that passes it is also admitted downstream (the downstream watermark is never ahead of this one), so the
     * local max is raised only by admitted bids. After a restore, the downstream operator may have retired windows
     * this operator's fresh watermark is still behind; the filter stays off (every bid forwarded) until the
     * watermark is 2 windows past the first one it saw.
     */
    static final class PreAgg extends AbstractStreamOperator<Cand>
        implements OneInputStreamOperator<RowData, Cand>, BoundedOneInput {
        // local max per open window end of this subtask; a handful at any time
        private transient long[] wends;
        private transient long[] maxs;
        private transient int n;
        private transient ArrayList<Cand> pending;
        private transient StreamRecord<Cand> out;
        private transient long wm;
        private transient boolean filterOn;
        private transient long filterFrom;
        private transient int lastIdx;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            filterOn = !ctx.isRestored();
            filterFrom = Long.MIN_VALUE;
        }

        @Override
        public void open() throws Exception {
            super.open();
            wends = new long[8];
            maxs = new long[8];
            n = 0;
            lastIdx = -1;
            pending = new ArrayList<>();
            out = new StreamRecord<>(null);
            wm = Long.MIN_VALUE;
        }

        private int idx(long wend) {
            int l = lastIdx;
            if (l >= 0 && l < n && wends[l] == wend) {
                return l;
            }
            for (int i = 0; i < n; i++) {
                if (wends[i] == wend) {
                    return lastIdx = i;
                }
            }
            if (n == wends.length) {
                wends = java.util.Arrays.copyOf(wends, n * 2);
                maxs = java.util.Arrays.copyOf(maxs, n * 2);
            }
            wends[n] = wend;
            maxs[n] = Long.MIN_VALUE;
            return lastIdx = n++;
        }

        @Override
        public void processElement(StreamRecord<RowData> r) {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            long wend = Math.floorDiv(t, W) * W + W;
            boolean isProbe = Math.floorMod(t, W) == 0;
            long first = isProbe ? t : wend;
            if (first <= wm) {
                throw new IllegalStateException("guard: bid_disorder: bid at t=" + t + " for window end " + first
                    + " arrived at watermark " + wm + ", after the window was emitted and retired");
            }
            long p = b.getLong(Plumbing.B_PRICE);
            boolean member = true, probe = isProbe;
            if (filterOn) {
                int i = idx(wend);
                member = p >= maxs[i];
                if (member) {
                    maxs[i] = p;
                }
                if (isProbe) {
                    probe = p >= maxs[idx(t)];
                }
                if (!member && !probe) {
                    return;
                }
            }
            pending.add(new Cand(wend, member, probe, b.getLong(Plumbing.B_AUCTION), b.getLong(Plumbing.B_BIDDER),
                p, t, b.isNullAt(Plumbing.B_EXTRA) ? null : b.getString(Plumbing.B_EXTRA).toString()));
        }

        private long localMax(long wend) {
            for (int i = 0; i < n; i++) {
                if (wends[i] == wend) {
                    return maxs[i];
                }
            }
            return Long.MIN_VALUE;
        }

        /** Sends the pending bids still at or above their windows' local max; forgets windows the watermark passed. */
        private void flush(long newWm) {
            for (Cand c : pending) {
                if (filterOn) {
                    c.member = c.member && c.price >= localMax(c.wend);
                    c.probe = c.probe && c.price >= localMax(c.t);
                    if (!c.member && !c.probe) {
                        continue;
                    }
                }
                output.collect(out.replace(c));
            }
            pending.clear();
            int k = 0;
            for (int i = 0; i < n; i++) {
                if (wends[i] > newWm) {
                    wends[k] = wends[i];
                    maxs[k++] = maxs[i];
                }
            }
            n = k;
            lastIdx = -1;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long now = mark.getTimestamp();
            flush(now);
            if (now > wm) {
                wm = now;
            }
            if (!filterOn && wm > Long.MIN_VALUE) {
                if (filterFrom == Long.MIN_VALUE) {
                    filterFrom = wm + 2 * W;
                } else if (wm >= filterFrom) {
                    filterOn = true;
                }
            }
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            flush(Long.MIN_VALUE);
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void endInput() {
            flush(Long.MIN_VALUE);
        }
    }

    /** One key: the Stage-3 summary per window end on the heap, OwnedState entry (0, wend). */
    static final class WindowMaxJoin extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Cand, RowData> {
        private transient HashMap<Long, Win> wins;
        private transient OwnedState st;
        private transient long wm;
        // largest window end emitted and retired; entry (1, 0) of every local key group, so that the guard
        // also holds right after a restore, before the first watermark
        private transient long retired;
        private transient int kgStart, kgEnd;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            wins = new HashMap<>();
            wm = Long.MIN_VALUE;
            retired = Long.MIN_VALUE;
            st = OwnedState.create(this, "windows", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                    if (part == 1) {
                        o.writeLong(retired);
                        return true;
                    }
                    Win w = wins.get(id);
                    if (w == null) {
                        return false;
                    }
                    o.writeLong(w.m);
                    o.writeInt(w.members.size());
                    for (Cand c : w.members) {
                        writeCand(c, o);
                    }
                    o.writeInt(w.probes.size());
                    for (Cand c : w.probes) {
                        writeCand(c, o);
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == 1) {
                        retired = Math.max(retired, in.readLong());
                        return;
                    }
                    Win w = new Win(id);
                    w.kg = kg;
                    w.m = in.readLong();
                    for (int i = in.readInt(); i > 0; i--) {
                        w.members.add(readCand(id, false, in));
                    }
                    for (int i = in.readInt(); i > 0; i--) {
                        w.probes.add(readCand(id, true, in));
                    }
                    wins.put(id, w);
                }
            });
            kgStart = st.keyGroups().getStartKeyGroup();
            kgEnd = st.keyGroups().getEndKeyGroup();
        }

        private static void writeCand(Cand c, DataOutputView o) throws IOException {
            o.writeLong(c.auction);
            o.writeLong(c.bidder);
            o.writeLong(c.price);
            o.writeLong(c.t);
            o.writeBoolean(c.extra != null);
            if (c.extra != null) {
                o.writeUTF(c.extra);
            }
        }

        private static Cand readCand(long wend, boolean probe, DataInputView in) throws IOException {
            long auction = in.readLong(), bidder = in.readLong(), price = in.readLong(), t = in.readLong();
            String extra = in.readBoolean() ? in.readUTF() : null;
            return new Cand(probe ? wend + W : wend, !probe, probe, auction, bidder, price, t, extra);
        }

        @Override
        public void processElement(StreamRecord<Cand> r) {
            Cand c = r.getValue();
            // both roles of the bid are checked before it changes any state
            long first = Math.floorMod(c.t, W) == 0 ? c.t : c.wend;
            if (first <= wm || first <= retired) {
                throw new IllegalStateException("guard: bid_disorder: bid at t=" + c.t + " for window end " + first
                    + " arrived at watermark " + wm + ", after the window was emitted and retired");
            }
            if (c.member) {
                Win w = win(c.wend);
                if (c.price >= w.m) {
                    w.addMember(c);
                    st.changed(0, c.wend);
                }
            }
            if (c.probe) {
                Win w = win(c.t);
                if (c.price >= w.m) {
                    w.addProbe(c);
                    st.changed(0, c.t);
                }
            }
        }

        private Win win(long wend) {
            Win w = wins.get(wend);
            if (w == null) {
                w = new Win(wend);
                w.kg = st.currentKeyGroup();
                wins.put(wend, w);
            }
            return w;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long now = mark.getTimestamp();
            if (now > wm) {
                wm = now;
                Iterator<Win> it = wins.values().iterator();
                ArrayList<Win> fired = null;
                while (it.hasNext()) {
                    Win w = it.next();
                    if (w.wend <= wm) {
                        if (fired == null) {
                            fired = new ArrayList<>();
                        }
                        fired.add(w);
                        it.remove();
                    }
                }
                if (fired != null) {
                    fired.sort((x, y) -> Long.compare(x.wend, y.wend));
                    for (Win w : fired) {
                        emit(w);
                        st.changedIn(w.kg, 0, w.wend);
                        retired = Math.max(retired, w.wend);
                    }
                    for (int kg = kgStart; kg <= kgEnd; kg++) {
                        st.changedIn(kg, 1, 0);
                    }
                }
            }
            super.processWatermark(mark);
        }

        private void emit(Win w) {
            if (w.m == Long.MIN_VALUE) {
                return;
            }
            for (Cand c : w.members) {
                output.collect(new StreamRecord<>(row(c)));
            }
            for (Cand c : w.probes) {
                if (c.price == w.m) {
                    output.collect(new StreamRecord<>(row(c)));
                }
            }
        }

        // INSERT is positional: sink column bidder gets B.price, price gets B.bidder (stage 1)
        private static RowData row(Cand c) {
            return GenericRowData.of(c.auction, c.price, c.bidder, TimestampData.fromEpochMillis(c.t),
                c.extra == null ? null : StringData.fromString(c.extra));
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }
}
