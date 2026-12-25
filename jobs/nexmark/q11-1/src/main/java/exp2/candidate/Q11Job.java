// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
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
import java.util.Map;

/**
 * Nexmark q11: bids per bidder session (event-time session windows, gap 10 s), with Flink's window semantics.
 *
 * <p>Stage 1: {@link Combine}, chained to the source, drops non-bids and folds consecutive bids of a bidder into a
 * partial session (start, end, count), the Stage-3 summary; it holds nothing across a watermark or a barrier.
 * Stage 2: {@link Sessions}, keyed by bidder, keeps the open sessions on the heap (open-addressing map bidder ->
 * chain of slots in primitive arrays, min-heap on end), fires them when the watermark passes their end, and
 * checkpoints them through {@link OwnedState} as entry (0, bidder).
 */
public final class Q11Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"bidder", "bid_count", "starttime", "endtime"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new TimestampType(3), new TimestampType(3)});

    static String[] key() {
        return new String[] {};
    }

    static final long GAP = 10_000L;

    /** (bidder, start, end, count) of a partial session. */
    static final TypeInformation<Tuple4<Long, Long, Long, Long>> PIECE =
        Types.TUPLE(Types.LONG, Types.LONG, Types.LONG, Types.LONG);

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events
            .transform("combine", PIECE, new Combine())
            .keyBy(p -> p.f0, Types.LONG)
            .transform("sessions", InternalTypeInfo.of(OUT), new Sessions());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** Pre-shuffle combiner: bidder -> one partial session, flushed on watermark, barrier, end of input or when full. */
    static final class Combine extends AbstractStreamOperator<Tuple4<Long, Long, Long, Long>>
        implements OneInputStreamOperator<RowData, Tuple4<Long, Long, Long, Long>>, BoundedOneInput {
        private static final int CAP = 1 << 15, MAX = CAP / 2;
        private transient long[] keys, starts, ends, counts;
        private transient boolean[] used;
        private transient int[] list;
        private transient int size;
        /** Slot of the last bidder seen (a split's hot bidder takes most bids), or -1. */
        private transient int last = -1;
        private transient Tuple4<Long, Long, Long, Long> outT;
        private transient StreamRecord<Tuple4<Long, Long, Long, Long>> outR;

        @Override
        public void open() throws Exception {
            super.open();
            keys = new long[CAP];
            starts = new long[CAP];
            ends = new long[CAP];
            counts = new long[CAP];
            used = new boolean[CAP];
            list = new int[MAX + 1];
            outT = new Tuple4<>();
            outR = new StreamRecord<>(outT);
        }

        @Override
        public void processElement(StreamRecord<RowData> r) throws Exception {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long bidder = b.getLong(Plumbing.B_BIDDER);
            long t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            int i = last;
            if (i < 0 || keys[i] != bidder || !used[i]) {
                i = (int) (mix(bidder) & (CAP - 1));
                while (used[i] && keys[i] != bidder) {
                    i = (i + 1) & (CAP - 1);
                }
                last = i;
            }
            if (used[i]) {
                if (t <= ends[i] && starts[i] <= t + GAP) {
                    starts[i] = Math.min(starts[i], t);
                    ends[i] = Math.max(ends[i], t + GAP);
                    counts[i]++;
                    return;
                }
                emit(i);
                starts[i] = t;
                ends[i] = t + GAP;
                counts[i] = 1;
                return;
            }
            used[i] = true;
            keys[i] = bidder;
            starts[i] = t;
            ends[i] = t + GAP;
            counts[i] = 1;
            list[size++] = i;
            if (size >= MAX) {
                flush();
            }
        }

        private void emit(int i) {
            outT.f0 = keys[i];
            outT.f1 = starts[i];
            outT.f2 = ends[i];
            outT.f3 = counts[i];
            outR.replace(outT, starts[i]);
            output.collect(outR);
        }

        private void flush() {
            for (int k = 0; k < size; k++) {
                int i = list[k];
                emit(i);
                used[i] = false;
            }
            size = 0;
            last = -1;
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

    static long mix(long x) {
        x *= 0x9E3779B97F4A7C15L;
        return x ^ (x >>> 29);
    }

    /** Keyed session operator, Flink's merging-window semantics (late = merged end - 1 <= watermark: dropped). */
    static final class Sessions extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple4<Long, Long, Long, Long>, RowData> {
        // bidder -> head slot (open addressing, backward-shift deletion)
        private transient long[] mKey;
        private transient int[] mVal;
        private transient int mMask, mSize;
        // slots: one open session each; chain of a bidder's sessions via next
        private transient long[] sBidder, sStart, sEnd, sCount;
        private transient int[] sNext, sGen, sKg;
        private transient int free, slotTop;
        // min-heap on end: (end, slot, gen)
        private transient long[] hEnd;
        private transient int[] hSlot, hGen;
        private transient int hSize;
        private transient long wm;
        private transient OwnedState st;
        private transient GenericRowData out;
        private transient StreamRecord<RowData> outR;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            mKey = new long[1 << 14];
            mVal = new int[1 << 14];
            Arrays.fill(mVal, -1);
            mMask = (1 << 14) - 1;
            int n = 1 << 13;
            sBidder = new long[n];
            sStart = new long[n];
            sEnd = new long[n];
            sCount = new long[n];
            sNext = new int[n];
            sGen = new int[n];
            sKg = new int[n];
            free = -1;
            hEnd = new long[n];
            hSlot = new int[n];
            hGen = new int[n];
            wm = Long.MIN_VALUE;
            out = new GenericRowData(4);
            outR = new StreamRecord<>(out);
            st = OwnedState.create(this, "sessions", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                    int s = get(id);
                    if (s < 0) {
                        return false;
                    }
                    int c = 0;
                    for (int x = s; x >= 0; x = sNext[x]) {
                        c++;
                    }
                    o.writeInt(c);
                    for (int x = s; x >= 0; x = sNext[x]) {
                        o.writeLong(sStart[x]);
                        o.writeLong(sEnd[x]);
                        o.writeLong(sCount[x]);
                    }
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    int c = in.readInt();
                    int head = -1;
                    for (int k = 0; k < c; k++) {
                        int x = alloc();
                        sBidder[x] = id;
                        sStart[x] = in.readLong();
                        sEnd[x] = in.readLong();
                        sCount[x] = in.readLong();
                        sKg[x] = kg;
                        sNext[x] = head;
                        head = x;
                        push(x);
                    }
                    put(id, head);
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Tuple4<Long, Long, Long, Long>> r) throws Exception {
            Tuple4<Long, Long, Long, Long> p = r.getValue();
            long bidder = p.f0;
            long s = p.f1, e = p.f2, c = p.f3;
            int head = get(bidder);
            // merged extent of the piece with every session it intersects (transitively)
            boolean grew = true;
            while (grew) {
                grew = false;
                for (int x = head; x >= 0; x = sNext[x]) {
                    if (sStart[x] <= e && s <= sEnd[x] && (sStart[x] < s || sEnd[x] > e)) {
                        s = Math.min(s, sStart[x]);
                        e = Math.max(e, sEnd[x]);
                        grew = true;
                    }
                }
            }
            if (e - 1 <= wm) {
                return; // late: Flink drops it from the (already fired) window
            }
            // remove the intersecting sessions, fold their counts
            int prev = -1;
            int x = head;
            while (x >= 0) {
                int nx = sNext[x];
                if (sStart[x] <= e && s <= sEnd[x]) {
                    c += sCount[x];
                    if (prev < 0) {
                        head = nx;
                    } else {
                        sNext[prev] = nx;
                    }
                    release(x);
                } else {
                    prev = x;
                }
                x = nx;
            }
            int y = alloc();
            sBidder[y] = bidder;
            sStart[y] = s;
            sEnd[y] = e;
            sCount[y] = c;
            sKg[y] = st.currentKeyGroup();
            sNext[y] = head;
            put(bidder, y);
            push(y);
            st.changed(0, bidder);
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long w = mark.getTimestamp();
            if (w > wm) {
                wm = w;
                while (hSize > 0 && hEnd[0] - 1 <= w) {
                    int x = hSlot[0];
                    int g = hGen[0];
                    long end = hEnd[0];
                    pop();
                    if (sGen[x] != g || sEnd[x] != end) {
                        continue; // stale
                    }
                    fire(x);
                }
            }
            super.processWatermark(mark);
        }

        private void fire(int x) {
            long bidder = sBidder[x];
            out.setField(0, bidder);
            out.setField(1, sCount[x]);
            out.setField(2, TimestampData.fromEpochMillis(sStart[x]));
            out.setField(3, TimestampData.fromEpochMillis(sEnd[x]));
            outR.replace(out, sEnd[x] - 1);
            output.collect(outR);
            int head = get(bidder);
            if (head == x) {
                head = sNext[x];
            } else {
                int q = head;
                while (sNext[q] != x) {
                    q = sNext[q];
                }
                sNext[q] = sNext[x];
            }
            if (head < 0) {
                remove(bidder);
            } else {
                put(bidder, head);
            }
            st.changedIn(sKg[x], 0, bidder);
            release(x);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        // ---- slots
        private int alloc() {
            int x;
            if (free >= 0) {
                x = free;
                free = sNext[x];
            } else {
                if (slotTop == sStart.length) {
                    int n = slotTop * 2;
                    sBidder = Arrays.copyOf(sBidder, n);
                    sStart = Arrays.copyOf(sStart, n);
                    sEnd = Arrays.copyOf(sEnd, n);
                    sCount = Arrays.copyOf(sCount, n);
                    sNext = Arrays.copyOf(sNext, n);
                    sGen = Arrays.copyOf(sGen, n);
                    sKg = Arrays.copyOf(sKg, n);
                }
                x = slotTop++;
            }
            sGen[x]++;
            return x;
        }

        private void release(int x) {
            sGen[x]++;
            sNext[x] = free;
            free = x;
        }

        // ---- heap
        private void push(int x) {
            if (hSize == hEnd.length) {
                int n = hSize * 2;
                hEnd = Arrays.copyOf(hEnd, n);
                hSlot = Arrays.copyOf(hSlot, n);
                hGen = Arrays.copyOf(hGen, n);
            }
            int i = hSize++;
            long e = sEnd[x];
            while (i > 0) {
                int p = (i - 1) >>> 1;
                if (hEnd[p] <= e) {
                    break;
                }
                hEnd[i] = hEnd[p];
                hSlot[i] = hSlot[p];
                hGen[i] = hGen[p];
                i = p;
            }
            hEnd[i] = e;
            hSlot[i] = x;
            hGen[i] = sGen[x];
        }

        private void pop() {
            int n = --hSize;
            if (n == 0) {
                return;
            }
            long e = hEnd[n];
            int sl = hSlot[n], g = hGen[n];
            int i = 0;
            while (true) {
                int l = 2 * i + 1;
                if (l >= n) {
                    break;
                }
                int m = (l + 1 < n && hEnd[l + 1] < hEnd[l]) ? l + 1 : l;
                if (hEnd[m] >= e) {
                    break;
                }
                hEnd[i] = hEnd[m];
                hSlot[i] = hSlot[m];
                hGen[i] = hGen[m];
                i = m;
            }
            hEnd[i] = e;
            hSlot[i] = sl;
            hGen[i] = g;
        }

        // ---- map bidder -> head slot (mVal -1 = empty)
        private int get(long k) {
            int i = (int) (mix(k) & mMask);
            while (mVal[i] >= 0) {
                if (mKey[i] == k) {
                    return mVal[i];
                }
                i = (i + 1) & mMask;
            }
            return -1;
        }

        private void put(long k, int v) {
            int i = (int) (mix(k) & mMask);
            while (mVal[i] >= 0) {
                if (mKey[i] == k) {
                    mVal[i] = v;
                    return;
                }
                i = (i + 1) & mMask;
            }
            mKey[i] = k;
            mVal[i] = v;
            if (++mSize * 2 > mMask) {
                rehash();
            }
        }

        private void remove(long k) {
            int i = (int) (mix(k) & mMask);
            while (mVal[i] >= 0) {
                if (mKey[i] == k) {
                    break;
                }
                i = (i + 1) & mMask;
            }
            if (mVal[i] < 0) {
                return;
            }
            mSize--;
            int j = i;
            while (true) {
                j = (j + 1) & mMask;
                if (mVal[j] < 0) {
                    break;
                }
                int h = (int) (mix(mKey[j]) & mMask);
                // move j to i if h is not cyclically in (i, j]
                if (i <= j ? (h <= i || h > j) : (h <= i && h > j)) {
                    mKey[i] = mKey[j];
                    mVal[i] = mVal[j];
                    i = j;
                }
            }
            mVal[i] = -1;
        }

        private void rehash() {
            long[] ok = mKey;
            int[] ov = mVal;
            int n = ok.length * 2;
            mKey = new long[n];
            mVal = new int[n];
            Arrays.fill(mVal, -1);
            mMask = n - 1;
            mSize = 0;
            for (int i = 0; i < ok.length; i++) {
                if (ov[i] >= 0) {
                    put(ok[i], ov[i]);
                }
            }
        }
    }
}
