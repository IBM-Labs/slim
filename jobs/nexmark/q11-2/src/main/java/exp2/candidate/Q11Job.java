// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple4;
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
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * Nexmark q11: bids per bidder session (10 s gap), with Flink's session-window semantics.
 *
 * <p>Stage 3 summary: per bidder a sorted list of disjoint sessions (start, last, count). A pre-aggregator chained to
 * the source merges a split's bids into partial sessions (the summary's merge) and flushes them on the watermark, a
 * checkpoint barrier, end of input or a full table. The keyed operator keeps the open sessions on the heap
 * (snapshotted through OwnedState, entry (0, bidder)), fires a session once the watermark reaches last + GAP - 1, and
 * drops it then, exactly as Flink's session window does; a record whose own window is already late and that merges
 * with no open session is dropped, as Flink drops it.
 */
public final class Q11Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"bidder", "bid_count", "starttime", "endtime"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new TimestampType(3), new TimestampType(3)});

    /** KEY of the skeleton: none (append-only output); passed inline, a static array is a mutable field. */

    static final long GAP = 10_000;

    /** (bidder, start, last, count) of a partial session. */
    static final TypeInformation<Tuple4<Long, Long, Long, Long>> PART =
        TypeInformation.of(new TypeHint<Tuple4<Long, Long, Long, Long>>() {});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events
            .transform("preagg", PART, new PreAgg())
            .keyBy(t -> t.f0, TypeInformation.of(Long.class))
            .transform("session", InternalTypeInfo.of(OUT), new SessionOp());

        Plumbing.sink(rows, OUT, new String[] {}, a);
        env.execute(a.get("job-name"));
    }

    /** Merges the bids of one source split into partial sessions per bidder; open-addressing table, no state. */
    static final class PreAgg extends AbstractStreamOperator<Tuple4<Long, Long, Long, Long>>
        implements OneInputStreamOperator<RowData, Tuple4<Long, Long, Long, Long>>, BoundedOneInput {
        private static final int CAP = 1 << 12;
        private static final int MAX = CAP / 2;
        private transient long[] keys, start, last, count;
        private transient boolean[] used;
        private transient int size;
        private transient long wm;
        private transient Tuple4<Long, Long, Long, Long> outT;
        private transient StreamRecord<Tuple4<Long, Long, Long, Long>> outR;

        @Override
        public void open() throws Exception {
            super.open();
            keys = new long[CAP];
            start = new long[CAP];
            last = new long[CAP];
            count = new long[CAP];
            used = new boolean[CAP];
            wm = Long.MIN_VALUE;
            outT = new Tuple4<>();
            outR = new StreamRecord<>(outT);
        }

        private void emit(long b, long s, long l, long c) {
            outT.f0 = b;
            outT.f1 = s;
            outT.f2 = l;
            outT.f3 = c;
            output.collect(outR);
        }

        @Override
        public void processElement(StreamRecord<RowData> r) {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData bid = e.getRow(Plumbing.BID_ROW, 7);
            long b = bid.getLong(Plumbing.B_BIDDER);
            long t = bid.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            if (t + GAP - 1 <= wm) {
                // its own window may be late downstream: let the session operator decide, record by record
                emit(b, t, t, 1);
                return;
            }
            int i = slot(b);
            if (used[i]) {
                if (t <= last[i] + GAP && t + GAP >= start[i]) {
                    if (t < start[i]) start[i] = t;
                    if (t > last[i]) last[i] = t;
                    count[i]++;
                    return;
                }
                emit(b, start[i], last[i], count[i]);
                start[i] = t;
                last[i] = t;
                count[i] = 1;
                return;
            }
            if (size >= MAX) {
                flush();
                i = slot(b);
            }
            used[i] = true;
            keys[i] = b;
            start[i] = t;
            last[i] = t;
            count[i] = 1;
            size++;
        }

        private int slot(long b) {
            int i = (int) (mix(b) & (CAP - 1));
            while (used[i] && keys[i] != b) {
                i = (i + 1) & (CAP - 1);
            }
            return i;
        }

        private void flush() {
            if (size == 0) return;
            for (int i = 0; i < CAP; i++) {
                if (used[i]) {
                    emit(keys[i], start[i], last[i], count[i]);
                    used[i] = false;
                }
            }
            size = 0;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            flush();
            wm = mark.getTimestamp();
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

    static long mix(long x) {
        x ^= x >>> 33;
        x *= 0xff51afd7ed558ccdL;
        x ^= x >>> 33;
        return x;
    }

    /** A bidder's open sessions: triples (start, last, count) sorted by start, and its scheduled firing time. */
    static final class Sessions {
        long sched;
        int n;
        long[] a = new long[3];
    }

    /** The session window per bidder, on the heap. */
    static final class SessionOp extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple4<Long, Long, Long, Long>, RowData> {
        private transient HashMap<Long, Sessions> map;
        private transient OwnedState st;
        // min-heap of (fire time, bidder); one valid entry per bidder (time == its sched), stale ones skipped
        private transient long[] hT, hB;
        private transient int hN;
        private transient long wm;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            map = new HashMap<>();
            hT = new long[1024];
            hB = new long[1024];
            hN = 0;
            wm = Long.MIN_VALUE;
            st = OwnedState.create(this, "sessions", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    Sessions s = map.get(id);
                    if (s == null || s.n == 0) return false;
                    out.writeInt(s.n);
                    for (int i = 0; i < 3 * s.n; i++) out.writeLong(s.a[i]);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    Sessions s = new Sessions();
                    s.n = in.readInt();
                    s.a = new long[3 * s.n];
                    for (int i = 0; i < 3 * s.n; i++) s.a[i] = in.readLong();
                    map.put(id, s);
                }
            });
            for (Map.Entry<Long, Sessions> e : map.entrySet()) {
                Sessions s = e.getValue();
                s.sched = minFire(s);
                push(s.sched, e.getKey());
            }
        }

        private static long minFire(Sessions s) {
            long m = Long.MAX_VALUE;
            for (int i = 0; i < s.n; i++) m = Math.min(m, s.a[3 * i + 1] + GAP - 1);
            return m;
        }

        private void push(long t, long b) {
            if (hN == hT.length) {
                hT = Arrays.copyOf(hT, hN * 2);
                hB = Arrays.copyOf(hB, hN * 2);
            }
            int i = hN++;
            while (i > 0) {
                int p = (i - 1) >>> 1;
                if (hT[p] <= t) break;
                hT[i] = hT[p];
                hB[i] = hB[p];
                i = p;
            }
            hT[i] = t;
            hB[i] = b;
        }

        private void pop() {
            long t = hT[--hN], b = hB[hN];
            int i = 0;
            while (true) {
                int c = 2 * i + 1;
                if (c >= hN) break;
                if (c + 1 < hN && hT[c + 1] < hT[c]) c++;
                if (hT[c] >= t) break;
                hT[i] = hT[c];
                hB[i] = hB[c];
                i = c;
            }
            hT[i] = t;
            hB[i] = b;
        }

        @Override
        public void processElement(StreamRecord<Tuple4<Long, Long, Long, Long>> r) {
            Tuple4<Long, Long, Long, Long> p = r.getValue();
            long b = p.f0, s = p.f1, l = p.f2, c = p.f3;
            Sessions ss = map.get(b);
            if (ss == null) {
                if (l + GAP - 1 <= wm) return; // late, merges with nothing: dropped as Flink drops it
                ss = new Sessions();
                ss.n = 1;
                ss.a[0] = s;
                ss.a[1] = l;
                ss.a[2] = c;
                ss.sched = l + GAP - 1;
                map.put(b, ss);
                push(ss.sched, b);
                st.changed(b);
                return;
            }
            long[] a = ss.a;
            int n = ss.n;
            // sessions intersecting [s, l + GAP): a contiguous run of the sorted list
            int lo = 0;
            while (lo < n && a[3 * lo + 1] + GAP < s) lo++;
            int hi = lo;
            while (hi < n && a[3 * hi] <= l + GAP) hi++;
            if (hi == lo) {
                if (l + GAP - 1 <= wm) return; // late, merges with nothing
                if (3 * (n + 1) > a.length) {
                    a = ss.a = Arrays.copyOf(a, 3 * (n + 2));
                }
                System.arraycopy(a, 3 * lo, a, 3 * lo + 3, 3 * (n - lo));
                a[3 * lo] = s;
                a[3 * lo + 1] = l;
                a[3 * lo + 2] = c;
                ss.n = n + 1;
            } else {
                long ms = Math.min(s, a[3 * lo]), ml = l, mc = c;
                for (int i = lo; i < hi; i++) {
                    ml = Math.max(ml, a[3 * i + 1]);
                    mc += a[3 * i + 2];
                }
                a[3 * lo] = ms;
                a[3 * lo + 1] = ml;
                a[3 * lo + 2] = mc;
                int rm = hi - lo - 1;
                if (rm > 0) {
                    System.arraycopy(a, 3 * hi, a, 3 * lo + 3, 3 * (n - hi));
                    ss.n = n - rm;
                }
            }
            long f = l + GAP - 1;
            if (f < ss.sched) {
                ss.sched = f;
                push(f, b);
            }
            st.changed(b);
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            wm = w;
            while (hN > 0 && hT[0] <= w) {
                long t = hT[0], b = hB[0];
                pop();
                Sessions ss = map.get(b);
                if (ss == null || ss.sched != t) continue; // stale
                long[] a = ss.a;
                int k = 0;
                for (int i = 0; i < ss.n; i++) {
                    long last = a[3 * i + 1];
                    if (last + GAP - 1 <= w) {
                        GenericRowData row = new GenericRowData(4);
                        row.setField(0, b);
                        row.setField(1, a[3 * i + 2]);
                        row.setField(2, TimestampData.fromEpochMillis(a[3 * i]));
                        row.setField(3, TimestampData.fromEpochMillis(last + GAP));
                        output.collect(new StreamRecord<>(row));
                    } else {
                        if (k != i) System.arraycopy(a, 3 * i, a, 3 * k, 3);
                        k++;
                    }
                }
                ss.n = k;
                Long key = b;
                if (k == 0) {
                    map.remove(key);
                } else {
                    ss.sched = minFire(ss);
                    push(ss.sched, b);
                }
                st.changedIn(st.keyGroupOf(key), 0, b);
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
