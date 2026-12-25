// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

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
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.PriorityQueue;

/**
 * Trace t6 (see t6.sql): pickups per (minute, pu_zone), an upsert stream.
 *
 * <p>Plan: source -> PreAgg (chained: drops dropoffs, counts pickups per (minute, zone), flushes partial counts when
 * its watermark closes a minute, before every checkpoint barrier, and at end of input) -> keyBy(minute, zone) ->
 * Agg (heap: per open minute a dense zone array plus a fallback map, checkpointed through OwnedState as entries
 * (part = epoch minute, id = zone) -> count; emits the final row and evicts the minute when the watermark passes
 * its end, emits changed rows before every barrier). Guard: bounded_disorder (a partial count of a minute already
 * closed by Agg's watermark stops the job).
 */
public final class T6Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"minute", "pu_zone", "pickups"},
        new LogicalType[] {Plumbing.varchar(), new BigIntType(), new BigIntType()});

    static String[] key() {
        return new String[] {"minute", "pu_zone"};
    }

    static final long MINUTE = 60_000L;
    /** Zone id standing for a null pu_zone. */
    static final long NULL_ZONE = Long.MIN_VALUE;
    /** Zones 0 .. DENSE-1 live in a dense array; others (and null) in a fallback map. */
    static final int DENSE = 512;

    static final TypeInformation<Tuple3<Long, Long, Long>> PARTIAL = Types.TUPLE(Types.LONG, Types.LONG, Types.LONG);

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<Tuple3<Long, Long, Long>> partial = events.transform("preagg", PARTIAL, new PreAgg());
        DataStream<RowData> rows = partial
            .keyBy(new PartialKey(), Types.LONG)
            .transform("agg", InternalTypeInfo.of(OUT), new Agg());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** Key of (minute, zone): a pure function, deterministic across JVMs. */
    static long key(long minute, long zone) {
        return minute * 1_000_003L + zone;
    }

    static final class PartialKey implements KeySelector<Tuple3<Long, Long, Long>, Long> {
        @Override
        public Long getKey(Tuple3<Long, Long, Long> t) {
            return key(t.f0, t.f1);
        }
    }

    /** Counts of one minute: dense zones plus a fallback map. */
    static final class Counts {
        final long minute;
        final long[] dense = new long[DENSE];
        final HashMap<Long, long[]> other = new HashMap<>();
        /** Agg only: changed zones since the last emission, whether a checkpoint holds this minute. */
        final long[] dmask = new long[DENSE / 64];
        java.util.HashSet<Long> odirty;
        boolean inDirty, persisted;

        void markDirty(long zone) {
            if (zone >= 0 && zone < DENSE) {
                dmask[(int) zone >>> 6] |= 1L << zone;
            } else {
                if (odirty == null) {
                    odirty = new java.util.HashSet<>();
                }
                odirty.add(zone);
            }
        }

        Counts(long minute) {
            this.minute = minute;
        }

        void add(long zone, long n) {
            if (zone >= 0 && zone < DENSE) {
                dense[(int) zone] += n;
            } else {
                other.computeIfAbsent(zone, z -> new long[1])[0] += n;
            }
        }

        long get(long zone) {
            if (zone >= 0 && zone < DENSE) {
                return dense[(int) zone];
            }
            long[] c = other.get(zone);
            return c == null ? 0 : c[0];
        }

        void set(long zone, long n) {
            if (zone >= 0 && zone < DENSE) {
                dense[(int) zone] = n;
            } else {
                other.put(zone, new long[] {n});
            }
        }
    }

    static String minuteString(long minute) {
        return LocalDateTime.ofEpochSecond(Math.multiplyExact(minute, 60L), 0, ZoneOffset.UTC).format(FMT);
    }

    static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");

    /** Chained to the source: pre-aggregates pickups per (minute, zone). Holds no checkpointed state. */
    static final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
            implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Long>>, BoundedOneInput {
        private static final int MAX_OPEN_MINUTES = 64;
        private static final int MAX_OTHER = 4096;
        private transient HashMap<Long, Counts> open;
        private transient Counts last;
        private transient int others;
        private transient StreamRecord<Tuple3<Long, Long, Long>> outRec;
        private transient Tuple3<Long, Long, Long> outVal;

        PreAgg() {
        }

        @Override
        public void open() throws Exception {
            super.open();
            open = new HashMap<>();
            outVal = new Tuple3<>();
            outRec = new StreamRecord<>(outVal);
        }

        @Override
        public void processElement(StreamRecord<RowData> r) {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PICKUP) {
                return;
            }
            RowData p = e.getRow(Plumbing.PICKUP_ROW, 4);
            long zone = p.isNullAt(Plumbing.P_PU_ZONE) ? NULL_ZONE : p.getLong(Plumbing.P_PU_ZONE);
            long minute = Math.floorDiv(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond(), MINUTE);
            Counts c = last;
            if (c == null || c.minute != minute) {
                c = open.get(minute);
                if (c == null) {
                    if (open.size() >= MAX_OPEN_MINUTES) {
                        flushAll();
                    }
                    c = new Counts(minute);
                    open.put(minute, c);
                }
                last = c;
            }
            if (zone < 0 || zone >= DENSE) {
                if (++others > MAX_OTHER) {
                    flushAll();
                    c = new Counts(minute);
                    open.put(minute, c);
                    last = c;
                }
            }
            c.add(zone, 1);
        }

        private void emit(Counts c) {
            outVal.f0 = c.minute;
            long[] d = c.dense;
            for (int z = 0; z < DENSE; z++) {
                if (d[z] != 0) {
                    outVal.f1 = (long) z;
                    outVal.f2 = d[z];
                    output.collect(outRec);
                }
            }
            for (Map.Entry<Long, long[]> o : c.other.entrySet()) {
                outVal.f1 = o.getKey();
                outVal.f2 = o.getValue()[0];
                output.collect(outRec);
            }
        }

        private void flushAll() {
            for (Counts c : open.values()) {
                emit(c);
            }
            open.clear();
            last = null;
            others = 0;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long wm = mark.getTimestamp();
            if (!open.isEmpty()) {
                Iterator<Counts> it = open.values().iterator();
                while (it.hasNext()) {
                    Counts c = it.next();
                    if ((c.minute + 1) * MINUTE - 1 <= wm) {
                        emit(c);
                        it.remove();
                        if (c == last) {
                            last = null;
                        }
                    }
                }
                if (open.isEmpty()) {
                    others = 0;
                }
            }
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            super.prepareSnapshotPreBarrier(checkpointId);
            flushAll();
        }

        @Override
        public void endInput() {
            flushAll();
        }
    }

    /**
     * Keyed by (minute, zone): the counts of the open minutes on the heap, through OwnedState. Changes are tracked
     * per zone in a dirty mask and marked in OwnedState (changedIn) right before the barrier, together with the
     * emission of the changed rows, so a minute opened and closed between two checkpoints costs the checkpoint
     * nothing; the entries of a closed minute that a checkpoint holds are marked one by one (deletes; dropPart
     * measured slower: OwnedState scans the dropped parts at every part switch of a key group's changes).
     */
    static final class Agg extends AbstractStreamOperator<RowData>
            implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData>, BoundedOneInput {
        private transient HashMap<Long, Counts> open;
        private transient PriorityQueue<Counts> byMinute;
        private transient ArrayList<Counts> dirty;
        private transient Counts last;
        private transient OwnedState st;
        private transient long watermark = Long.MIN_VALUE;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            open = new HashMap<>();
            byMinute = new PriorityQueue<>((x, y) -> Long.compare(x.minute, y.minute));
            dirty = new ArrayList<>();
            last = null;
            watermark = Long.MIN_VALUE;
            st = OwnedState.create(this, "counts", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    Counts c = open.get(part);
                    if (c == null) {
                        return false;
                    }
                    long n = c.get(id);
                    if (n == 0) {
                        return false;
                    }
                    out.writeLong(n);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    Counts c = open.get(part);
                    if (c == null) {
                        c = new Counts(part);
                        c.persisted = true;
                        open.put(part, c);
                        byMinute.add(c);
                    }
                    c.set(id, in.readLong());
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) {
            Tuple3<Long, Long, Long> t = r.getValue();
            long minute = t.f0;
            long zone = t.f1;
            if ((minute + 1) * MINUTE - 1 <= watermark) {
                throw new IllegalStateException("guard: bounded_disorder: pickups of minute " + minuteString(minute)
                    + " zone " + zone + " arrived after the watermark " + watermark + " closed that minute");
            }
            Counts c = last;
            if (c == null || c.minute != minute) {
                c = open.get(minute);
                if (c == null) {
                    c = new Counts(minute);
                    open.put(minute, c);
                    byMinute.add(c);
                }
                last = c;
            }
            c.add(zone, t.f2);
            c.markDirty(zone);
            if (!c.inDirty) {
                c.inDirty = true;
                dirty.add(c);
            }
        }

        /** Emits the changed rows of c; with mark, also marks them changed in OwnedState. Clears c's dirty mask. */
        private void emitDirty(Counts c, boolean mark) {
            StringData m = StringData.fromString(minuteString(c.minute));
            long[] d = c.dense;
            long[] mask = c.dmask;
            for (int w = 0; w < mask.length; w++) {
                long bits = mask[w];
                while (bits != 0) {
                    int z = (w << 6) + Long.numberOfTrailingZeros(bits);
                    bits &= bits - 1;
                    output.collect(new StreamRecord<>(GenericRowData.of(m, (long) z, d[z])));
                    if (mark) {
                        st.changedIn(st.keyGroupOf(key(c.minute, z)), c.minute, z);
                    }
                }
                mask[w] = 0;
            }
            if (c.odirty != null) {
                for (long z : c.odirty) {
                    output.collect(new StreamRecord<>(
                        GenericRowData.of(m, z == NULL_ZONE ? null : z, c.other.get(z)[0])));
                    if (mark) {
                        st.changedIn(st.keyGroupOf(key(c.minute, z)), c.minute, z);
                    }
                }
                c.odirty.clear();
            }
            c.inDirty = false;
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            watermark = Math.max(watermark, mark.getTimestamp());
            Counts c;
            while ((c = byMinute.peek()) != null && (c.minute + 1) * MINUTE - 1 <= watermark) {
                byMinute.poll();
                open.remove(c.minute);
                if (c.inDirty) {
                    emitDirty(c, false);
                }
                if (c.persisted) {
                    deleteAll(c);
                }
                if (c == last) {
                    last = null;
                }
            }
            super.processWatermark(mark);
        }

        /** Marks every entry of a closed minute that a checkpoint holds: the codec no longer finds it (a delete). */
        private void deleteAll(Counts c) {
            long[] d = c.dense;
            for (int z = 0; z < DENSE; z++) {
                if (d[z] != 0) {
                    st.changedIn(st.keyGroupOf(key(c.minute, z)), c.minute, z);
                }
            }
            for (long z : c.other.keySet()) {
                st.changedIn(st.keyGroupOf(key(c.minute, z)), c.minute, z);
            }
        }

        private void flushDirty(boolean mark) {
            for (Counts c : dirty) {
                if (c.inDirty && open.get(c.minute) == c) {
                    emitDirty(c, mark);
                    if (mark) {
                        c.persisted = true;
                    }
                }
            }
            dirty.clear();
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            super.prepareSnapshotPreBarrier(checkpointId);
            flushDirty(true);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void endInput() {
            flushDirty(true);
        }
    }
}
