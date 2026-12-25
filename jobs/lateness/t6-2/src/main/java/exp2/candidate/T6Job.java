// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.common.typeinfo.TypeInformation;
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

/**
 * Trace t6 (see t6.sql): pickups per (minute, pu_zone), an upsert stream.
 *
 * <p>source -> PreAgg (chained: drops dropoffs, projects a pickup to (epoch minute, zone), counts per
 * (minute, zone) in a small open-addressing table, flushed on every watermark, before every checkpoint barrier,
 * at end of input and when the table fills) -> keyBy(zone) -> Agg (open minutes on the heap, one dense long[266]
 * per minute with a map fallback, checkpointed through OwnedState as (part = minute, id = zone) -> count).
 * Agg emits a minute's changed counts when the watermark passes the minute's end, then evicts the minute
 * (no_late_records); it also emits changed counts before every barrier, so open minutes are committed too.
 */
public final class T6Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"minute", "pu_zone", "pickups"},
        new LogicalType[] {Plumbing.varchar(), new BigIntType(), new BigIntType()});

    /** The upsert key (minute, pu_zone); built in main, not a static array (arrays are mutable). */

    /** Id of a NULL zone (an entry id and a key). */
    static final long NULL_ZONE = Long.MIN_VALUE;
    static final int DENSE = 266;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<Partial> partials = events
            .transform("preagg", TypeInformation.of(Partial.class), new PreAgg());
        DataStream<RowData> rows = partials
            .keyBy(new ZoneKey())
            .transform("agg", InternalTypeInfo.of(OUT), new Agg());

        String[] key = {"minute", "pu_zone"};
        Plumbing.sink(rows, OUT, key, a);
        env.execute(a.get("job-name"));
    }

    /** A partial count of (minute, zone). */
    public static final class Partial {
        public long minute;
        public long zone; // NULL_ZONE for a NULL pu_zone
        public long count;

        public Partial() {}
    }

    static final class ZoneKey implements KeySelector<Partial, Long> {
        @Override
        public Long getKey(Partial p) {
            return p.zone;
        }
    }

    static long minuteEnd(long minute) {
        return minute * 60000L + 59999L;
    }

    /** Pre-aggregation before the shuffle; holds nothing across a checkpoint barrier. */
    static final class PreAgg extends AbstractStreamOperator<Partial>
        implements OneInputStreamOperator<RowData, Partial>, BoundedOneInput {
        private static final int CAP = 1 << 13, MASK = CAP - 1, MAX_FILL = CAP / 2;
        private transient long[] keys;   // minute << 16 | zone, EMPTY when free
        private transient long[] counts;
        private transient int[] used;
        private transient int size;
        private transient Partial out;
        private transient StreamRecord<Partial> rec;
        private static final long EMPTY = Long.MIN_VALUE;

        @Override
        public void open() throws Exception {
            super.open();
            keys = new long[CAP];
            java.util.Arrays.fill(keys, EMPTY);
            counts = new long[CAP];
            used = new int[MAX_FILL + 1];
            out = new Partial();
            rec = new StreamRecord<>(out);
        }

        @Override
        public void processElement(StreamRecord<RowData> r) {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PICKUP) {
                return;
            }
            RowData p = e.getRow(Plumbing.PICKUP_ROW, 4);
            long minute = Math.floorDiv(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond(), 60000L);
            long zone = p.isNullAt(Plumbing.P_PU_ZONE) ? NULL_ZONE : p.getLong(Plumbing.P_PU_ZONE);
            if (zone < 0 || zone >= 65536 || minute < -(1L << 46) || minute >= (1L << 46)) {
                emit(minute, zone, 1);
                return;
            }
            long k = (minute << 16) | zone;
            int h = (int) (k * 0x9E3779B97F4A7C15L >>> 51) & MASK;
            while (true) {
                long kk = keys[h];
                if (kk == k) {
                    counts[h]++;
                    return;
                }
                if (kk == EMPTY) {
                    keys[h] = k;
                    counts[h] = 1;
                    used[size++] = h;
                    if (size >= MAX_FILL) {
                        flush();
                    }
                    return;
                }
                h = (h + 1) & MASK;
            }
        }

        private void emit(long minute, long zone, long count) {
            out.minute = minute;
            out.zone = zone;
            out.count = count;
            output.collect(rec);
        }

        private void flush() {
            for (int i = 0; i < size; i++) {
                int h = used[i];
                long k = keys[h];
                emit(k >> 16, k & 0xFFFF, counts[h]);
                keys[h] = EMPTY;
            }
            size = 0;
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

    /** The open counts of one minute: dense by zone, with a fallback for other zones. */
    static final class MinuteRow {
        final long minute;
        final long[] cnt = new long[DENSE];
        final boolean[] dirty = new boolean[DENSE];
        final int[] dirtyList = new int[DENSE];
        int nDirty;
        boolean listed; // in dirtyRows
        HashMap<Long, long[]> other; // zone -> {count, dirty}

        MinuteRow(long minute) {
            this.minute = minute;
        }
    }

    /** Keyed by zone; heap state of the open minutes through OwnedState. */
    static final class Agg extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Partial, RowData>, BoundedOneInput {
        private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");
        private transient HashMap<Long, MinuteRow> open;
        private transient ArrayList<MinuteRow> dirtyRows;
        private transient OwnedState st;
        private transient long wm;
        private transient long minOpenEnd;
        private transient MinuteRow last;
        private transient int[] denseKg;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            open = new HashMap<>();
            dirtyRows = new ArrayList<>();
            wm = Long.MIN_VALUE;
            last = null;
            denseKg = new int[DENSE];
            for (int z = 0; z < DENSE; z++) {
                denseKg[z] = org.apache.flink.runtime.state.KeyGroupRangeAssignment.assignToKeyGroup(
                    (Long) (long) z, Plumbing.MAX_PARALLELISM);
            }
            minOpenEnd = Long.MAX_VALUE;
            st = OwnedState.create(this, "counts", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    MinuteRow row = open.get(part);
                    if (row == null) {
                        return false;
                    }
                    long c;
                    if (id >= 0 && id < DENSE) {
                        c = row.cnt[(int) id];
                    } else {
                        long[] v = row.other == null ? null : row.other.get(id);
                        c = v == null ? 0 : v[0];
                    }
                    if (c == 0) {
                        return false;
                    }
                    out.writeLong(c);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    long c = in.readLong();
                    MinuteRow row = row(part);
                    if (id >= 0 && id < DENSE) {
                        row.cnt[(int) id] = c;
                    } else {
                        if (row.other == null) {
                            row.other = new HashMap<>();
                        }
                        row.other.put(id, new long[] {c, 0});
                    }
                }
            });
        }

        private MinuteRow row(long minute) {
            if (last != null && last.minute == minute) {
                return last;
            }
            MinuteRow row = open.get(minute);
            if (row == null) {
                row = new MinuteRow(minute);
                open.put(minute, row);
                minOpenEnd = Math.min(minOpenEnd, minuteEnd(minute));
            }
            last = row;
            return row;
        }

        @Override
        public void processElement(StreamRecord<Partial> r) {
            Partial p = r.getValue();
            if (minuteEnd(p.minute) <= wm) {
                throw new IllegalStateException("guard: no_late_records: pickup of minute " + p.minute
                    + " zone " + p.zone + " arrived after the watermark " + wm + " closed that minute");
            }
            MinuteRow row = row(p.minute);
            long z = p.zone;
            if (!row.listed) {
                row.listed = true;
                dirtyRows.add(row);
            }
            if (z >= 0 && z < DENSE) {
                int i = (int) z;
                row.cnt[i] += p.count;
                if (!row.dirty[i]) {
                    // dirty flags are cleared only by an emission, which precedes every snapshot: a dirty
                    // entry is already marked since the last snapshot
                    row.dirty[i] = true;
                    row.dirtyList[row.nDirty++] = i;
                    st.changed(p.minute, z);
                }
                return;
            } else {
                if (row.other == null) {
                    row.other = new HashMap<>();
                }
                long[] v = row.other.computeIfAbsent(z, k -> new long[2]);
                v[0] += p.count;
                v[1] = 1;
            }
            st.changed(p.minute, z);
        }

        private void emitDirty(MinuteRow row) {
            StringData m = null;
            for (int j = 0; j < row.nDirty; j++) {
                int i = row.dirtyList[j];
                row.dirty[i] = false;
                if (m == null) {
                    m = minuteString(row.minute);
                }
                output.collect(new StreamRecord<>(GenericRowData.of(m, (long) i, row.cnt[i])));
            }
            row.nDirty = 0;
            row.listed = false;
            if (row.other != null) {
                for (Map.Entry<Long, long[]> e : row.other.entrySet()) {
                    long[] v = e.getValue();
                    if (v[1] != 0) {
                        v[1] = 0;
                        if (m == null) {
                            m = minuteString(row.minute);
                        }
                        long z = e.getKey();
                        output.collect(new StreamRecord<>(
                            GenericRowData.of(m, z == NULL_ZONE ? null : z, v[0])));
                    }
                }
            }
        }

        private static StringData minuteString(long minute) {
            return StringData.fromString(
                LocalDateTime.ofEpochSecond(minute * 60L, 0, ZoneOffset.UTC).format(FMT));
        }

        private void emitAllDirty() {
            for (MinuteRow row : dirtyRows) {
                emitDirty(row);
            }
            dirtyRows.clear();
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            wm = Math.max(wm, mark.getTimestamp());
            if (minOpenEnd <= wm) {
                long next = Long.MAX_VALUE;
                Iterator<MinuteRow> it = open.values().iterator();
                while (it.hasNext()) {
                    MinuteRow row = it.next();
                    long end = minuteEnd(row.minute);
                    if (end <= wm) {
                        emitDirty(row);
                        it.remove();
                        retire(row);
                    } else {
                        next = Math.min(next, end);
                    }
                }
                minOpenEnd = next;
                last = null;
                if (!dirtyRows.isEmpty()) {
                    dirtyRows.removeIf(r -> !open.containsKey(r.minute) || open.get(r.minute) != r);
                }
            }
            super.processWatermark(mark);
        }

        /** Marks every entry of an evicted row: the codec no longer finds it, so it is deleted. */
        private void retire(MinuteRow row) {
            for (int z = 0; z < DENSE; z++) {
                if (row.cnt[z] != 0) {
                    st.changedIn(denseKg[z], row.minute, z);
                }
            }
            if (row.other != null) {
                for (long z : row.other.keySet()) {
                    st.changedIn(st.keyGroupOf(z), row.minute, z);
                }
            }
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            emitAllDirty();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void endInput() {
            emitAllDirty();
        }
    }
}
