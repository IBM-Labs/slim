// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple3;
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
 * Trace t2 (see t2.sql): the 10 busiest pickup zones per 1-hour tumbling window of pickup time.
 *
 * <p>Three operators: a stateless pre-aggregator chained to the source (pickups only, counts per (window, zone) in a
 * dense long[] per open window, flushed on every watermark, before a checkpoint barrier and at end of input); the
 * window_agg operator keyed by pu_zone (per key group, window index -> dense counts, OwnedState page per (key group,
 * window)); the window_rank operator keyed by window_start (top-10 per window, OwnedState entry per window). Both
 * fire when the watermark reaches the window's max timestamp (end - 1), as Flink's windows, and drop partial counts
 * of windows that have already fired. No processing time anywhere.
 */
public final class T2Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"window_start", "window_end", "pu_zone", "num"},
        new LogicalType[] {new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType()});

    static final long HOUR = 3_600_000L;
    /** Dense zone range; zones outside it (and null, encoded as NULL_ZONE) go to a fallback map. */
    static final int ZONES = 266;
    static final long NULL_ZONE = Long.MIN_VALUE;
    /** OwnedState part of a key group's fired horizon (the last watermark that fired a window there). */
    static final long HPART = Long.MIN_VALUE;

    static final TypeInformation<Tuple3<Long, Long, Long>> T3 = Types.TUPLE(Types.LONG, Types.LONG, Types.LONG);

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<Tuple3<Long, Long, Long>> partials = events
            .transform("preagg", T3, new PreAgg()).name("preagg");
        DataStream<Tuple3<Long, Long, Long>> counts = partials
            .keyBy(new ZoneKey())
            .transform("window_agg", T3, new WindowAgg()).name("window_agg");
        DataStream<RowData> rows = counts
            .keyBy(new WindowKey())
            .transform("window_rank", InternalTypeInfo.of(OUT), new WindowRank()).name("window_rank");

        Plumbing.sink(rows, OUT, new String[] {}, a); // KEY = {}: append-only output
        env.execute(a.get("job-name"));
    }

    static final class ZoneKey implements KeySelector<Tuple3<Long, Long, Long>, Long> {
        public Long getKey(Tuple3<Long, Long, Long> t) { return t.f1; }
    }

    static final class WindowKey implements KeySelector<Tuple3<Long, Long, Long>, Long> {
        public Long getKey(Tuple3<Long, Long, Long> t) { return t.f0; }
    }

    static long windowStart(long t) { return Math.floorDiv(t, HOUR) * HOUR; }

    /** Counts of one window: dense by zone, with a fallback map for other zones. */
    static final class WinCounts {
        final long[] dense = new long[ZONES];
        HashMap<Long, Long> extra;

        void add(long zone, long n) {
            if (zone >= 0 && zone < ZONES) {
                dense[(int) zone] += n;
            } else {
                if (extra == null) extra = new HashMap<>();
                extra.merge(zone, n, Long::sum);
            }
        }
    }

    /** Pre-aggregation before the shuffle: stateless, all pending counts are flushed before every barrier. */
    static final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
            implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Long>>, BoundedOneInput {
        private transient long[] ws;
        private transient WinCounts[] wins;
        private transient int n;
        private transient Tuple3<Long, Long, Long> out;
        private transient StreamRecord<Tuple3<Long, Long, Long>> rec;

        @Override
        public void open() throws Exception {
            super.open();
            ws = new long[4];
            wins = new WinCounts[4];
            out = new Tuple3<>();
            rec = new StreamRecord<>(out);
        }

        @Override
        public void processElement(StreamRecord<RowData> r) {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PICKUP) return;
            RowData p = e.getRow(Plumbing.PICKUP_ROW, 4);
            if (p.isNullAt(Plumbing.P_DATE_TIME)) return;
            long w = windowStart(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond());
            long zone = p.isNullAt(Plumbing.P_PU_ZONE) ? NULL_ZONE : p.getLong(Plumbing.P_PU_ZONE);
            WinCounts c = null;
            for (int i = 0; i < n; i++) {
                if (ws[i] == w) { c = wins[i]; break; }
            }
            if (c == null) {
                if (n == ws.length) {
                    ws = java.util.Arrays.copyOf(ws, n * 2);
                    wins = java.util.Arrays.copyOf(wins, n * 2);
                }
                c = wins[n];
                if (c == null) { c = new WinCounts(); wins[n] = c; }
                ws[n++] = w;
            }
            c.add(zone, 1);
        }

        private void flush() {
            for (int i = 0; i < n; i++) {
                WinCounts c = wins[i];
                long w = ws[i];
                long[] d = c.dense;
                for (int z = 0; z < ZONES; z++) {
                    if (d[z] != 0) {
                        emit(w, z, d[z]);
                        d[z] = 0;
                    }
                }
                if (c.extra != null) {
                    for (Map.Entry<Long, Long> x : c.extra.entrySet()) emit(w, x.getKey(), x.getValue());
                    c.extra = null;
                }
            }
            n = 0;
        }

        private void emit(long w, long zone, long cnt) {
            out.f0 = w;
            out.f1 = zone;
            out.f2 = cnt;
            output.collect(rec);
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            flush();
            super.processWatermark(mark);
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

    /** window_agg: final count per (window, pu_zone), keyed by pu_zone; emitted when the window fires. */
    static final class WindowAgg extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
            implements OneInputStreamOperator<Tuple3<Long, Long, Long>, Tuple3<Long, Long, Long>> {
        /** Per key group (index kg - start): window start -> counts of that key group's zones. */
        private transient HashMap<Long, WinCounts>[] groups;
        private transient int start;
        private transient OwnedState st;
        private transient long wm;
        /** Per key group: the watermark that last fired a window (kept across restores). */
        private transient long[] fired;
        private transient Tuple3<Long, Long, Long> out;
        private transient StreamRecord<Tuple3<Long, Long, Long>> rec;

        @Override
        @SuppressWarnings("unchecked")
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            wm = Long.MIN_VALUE;
            out = new Tuple3<>();
            rec = new StreamRecord<>(out);
            org.apache.flink.runtime.state.KeyGroupRange range = org.apache.flink.runtime.state.KeyGroupRangeAssignment
                .computeKeyGroupRangeForOperatorIndex(Plumbing.MAX_PARALLELISM,
                    getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            start = range.getStartKeyGroup();
            groups = new HashMap[range.getNumberOfKeyGroups()];
            fired = new long[groups.length];
            java.util.Arrays.fill(fired, Long.MIN_VALUE);
            for (int i = 0; i < groups.length; i++) groups[i] = new HashMap<>();
            st = OwnedState.create(this, "counts", new OwnedState.Codec() {
                public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                    if (part == HPART) { o.writeLong(fired[kg - start]); return true; }
                    WinCounts c = groups[kg - start].get(part);
                    if (c == null) return false;
                    int k = 0;
                    for (int z = 0; z < ZONES; z++) if (c.dense[z] != 0) k++;
                    int x = c.extra == null ? 0 : c.extra.size();
                    o.writeInt(k + x);
                    for (int z = 0; z < ZONES; z++) {
                        if (c.dense[z] != 0) { o.writeLong(z); o.writeLong(c.dense[z]); }
                    }
                    if (c.extra != null) {
                        for (Map.Entry<Long, Long> e : c.extra.entrySet()) {
                            o.writeLong(e.getKey()); o.writeLong(e.getValue());
                        }
                    }
                    return true;
                }

                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == HPART) { fired[kg - start] = in.readLong(); return; }
                    WinCounts c = groups[kg - start].computeIfAbsent(part, p -> new WinCounts());
                    int k = in.readInt();
                    for (int i = 0; i < k; i++) {
                        long z = in.readLong();
                        c.add(z, in.readLong());
                    }
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) {
            Tuple3<Long, Long, Long> t = r.getValue();
            long w = t.f0;
            int g = st.currentKeyGroup() - start;
            if (w + HOUR - 1 <= Math.max(wm, fired[g])) return; // window already fired: dropped, as in Flink's windows
            groups[g].computeIfAbsent(w, p -> new WinCounts()).add(t.f1, t.f2);
            st.changed(w, 0);
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long ts = mark.getTimestamp();
            if (ts > wm) {
                wm = ts;
                for (int g = 0; g < groups.length; g++) {
                    HashMap<Long, WinCounts> m = groups[g];
                    if (m.isEmpty()) continue;
                    Iterator<Map.Entry<Long, WinCounts>> it = m.entrySet().iterator();
                    while (it.hasNext()) {
                        Map.Entry<Long, WinCounts> e = it.next();
                        long w = e.getKey();
                        if (w + HOUR - 1 > ts) continue;
                        WinCounts c = e.getValue();
                        for (int z = 0; z < ZONES; z++) if (c.dense[z] != 0) emit(w, z, c.dense[z]);
                        if (c.extra != null) {
                            for (Map.Entry<Long, Long> x : c.extra.entrySet()) emit(w, x.getKey(), x.getValue());
                        }
                        it.remove();
                        st.changedIn(g + start, w, 0);
                        if (fired[g] < ts) { fired[g] = ts; st.changedIn(g + start, HPART, 0); }
                    }
                }
            }
            super.processWatermark(mark);
        }

        private void emit(long w, long zone, long cnt) {
            out.f0 = w;
            out.f1 = zone;
            out.f2 = cnt;
            output.collect(rec);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }

    /** Top-10 rows of one window, sorted by (num DESC, pu_zone ASC). */
    static final class Top10 {
        final long[] zone = new long[10];
        final long[] num = new long[10];
        int n;

        static boolean better(long n1, long z1, long n2, long z2) {
            return n1 > n2 || (n1 == n2 && z1 < z2);
        }

        void offer(long z, long c) {
            if (n == 10 && !better(c, z, num[9], zone[9])) return;
            int i = n < 10 ? n++ : 9;
            while (i > 0 && better(c, z, num[i - 1], zone[i - 1])) {
                zone[i] = zone[i - 1];
                num[i] = num[i - 1];
                i--;
            }
            zone[i] = z;
            num[i] = c;
        }
    }

    /** window_rank: top-10 per window, keyed by window_start; emitted and deleted when the window fires. */
    static final class WindowRank extends AbstractStreamOperator<RowData>
            implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData> {
        private transient HashMap<Long, Top10>[] groups;
        private transient int start;
        private transient OwnedState st;
        private transient long wm;
        /** Per key group: the watermark that last fired a window (kept across restores). */
        private transient long[] fired;

        @Override
        @SuppressWarnings("unchecked")
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            wm = Long.MIN_VALUE;
            org.apache.flink.runtime.state.KeyGroupRange range = org.apache.flink.runtime.state.KeyGroupRangeAssignment
                .computeKeyGroupRangeForOperatorIndex(Plumbing.MAX_PARALLELISM,
                    getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
            start = range.getStartKeyGroup();
            groups = new HashMap[range.getNumberOfKeyGroups()];
            fired = new long[groups.length];
            java.util.Arrays.fill(fired, Long.MIN_VALUE);
            for (int i = 0; i < groups.length; i++) groups[i] = new HashMap<>();
            st = OwnedState.create(this, "top10", new OwnedState.Codec() {
                public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                    if (part == HPART) { o.writeLong(fired[kg - start]); return true; }
                    Top10 t = groups[kg - start].get(part);
                    if (t == null) return false;
                    o.writeInt(t.n);
                    for (int i = 0; i < t.n; i++) { o.writeLong(t.zone[i]); o.writeLong(t.num[i]); }
                    return true;
                }

                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == HPART) { fired[kg - start] = in.readLong(); return; }
                    Top10 t = groups[kg - start].computeIfAbsent(part, p -> new Top10());
                    int k = in.readInt();
                    for (int i = 0; i < k; i++) {
                        long z = in.readLong();
                        t.offer(z, in.readLong());
                    }
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) {
            Tuple3<Long, Long, Long> t = r.getValue();
            long w = t.f0;
            int g = st.currentKeyGroup() - start;
            if (w + HOUR - 1 <= Math.max(wm, fired[g])) return;
            groups[g].computeIfAbsent(w, p -> new Top10()).offer(t.f1, t.f2);
            st.changed(w, 0);
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long ts = mark.getTimestamp();
            if (ts > wm) {
                wm = ts;
                for (int g = 0; g < groups.length; g++) {
                    HashMap<Long, Top10> m = groups[g];
                    if (m.isEmpty()) continue;
                    Iterator<Map.Entry<Long, Top10>> it = m.entrySet().iterator();
                    while (it.hasNext()) {
                        Map.Entry<Long, Top10> e = it.next();
                        long w = e.getKey();
                        if (w + HOUR - 1 > ts) continue;
                        Top10 t = e.getValue();
                        for (int i = 0; i < t.n; i++) {
                            GenericRowData row = new GenericRowData(4);
                            row.setField(0, TimestampData.fromEpochMillis(w));
                            row.setField(1, TimestampData.fromEpochMillis(w + HOUR));
                            row.setField(2, t.zone[i] == NULL_ZONE ? null : t.zone[i]);
                            row.setField(3, t.num[i]);
                            output.collect(new StreamRecord<>(row));
                        }
                        it.remove();
                        st.changedIn(g + start, w, 0);
                        if (fired[g] < ts) { fired[g] = ts; st.changedIn(g + start, HPART, 0); }
                    }
                }
            }
            super.processWatermark(mark);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }
}
