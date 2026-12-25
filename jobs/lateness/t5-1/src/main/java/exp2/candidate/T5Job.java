// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple3;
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
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * Trace t5 (see t5.sql): pickups per (hour, pu_zone), upsert.
 *
 * <p>Source -> {@link Project} (chained: keeps pickups only, projects them to (epoch hour, zone, trip)) -> keyBy(zone) ->
 * {@link Count} (heap counters per live hour, checkpointed through {@link OwnedState}; emits changed counts before
 * every checkpoint barrier; evicts an hour once the watermark passes its end, guarded by bounded_disorder).
 */
public final class T5Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"hour", "pu_zone", "pickups"},
        new LogicalType[] {Plumbing.varchar(), new BigIntType(), new BigIntType()});

    static final long HOUR_MS = 3_600_000L;
    /** Zone code of a NULL pu_zone. */
    static final long NULL_ZONE = Long.MIN_VALUE;
    /** Trip code of a NULL trip (used only in guard messages). */
    static final long NULL_TRIP = Long.MIN_VALUE;
    /** Dense counters for zones 0..DENSE-1; other zones go to a fallback map. */
    static final int DENSE = 266;
    /**
     * An hour is evicted only once the watermark is this far past its end; until then late partials are counted.
     * Flink registers a split's watermark only when its first record is fetched, so at start-up an operator's
     * watermark can run well ahead of a split that has not been read yet (no bounded_disorder violation): the margin
     * keeps such records exact. At full replay speed a split that starts a few seconds late is already more than a
     * day of event time behind, so the margin is 30 days: 720 more live hours of 266 counters (~2 MB) per subtask.
     */
    static final long RETAIN_MS = 30 * 24 * HOUR_MS;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        TypeInformation<Tuple3<Long, Long, Long>> partialType =
            TypeInformation.of(new TypeHint<Tuple3<Long, Long, Long>>() {});
        DataStream<RowData> rows = events
            .transform("project", partialType, new Project())
            .keyBy(p -> p.f1, TypeInformation.of(Long.class))
            .transform("count", InternalTypeInfo.of(OUT), new Count());

        String[] KEY = {"hour", "pu_zone"};
        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }

    /** DATE_FORMAT(ts, 'yyyy-MM-dd HH') of an epoch hour (timestamps carry wall-clock time as UTC epoch). */
    static String hourString(long hour) {
        LocalDateTime t = LocalDateTime.ofEpochSecond(hour * 3600L, 0, ZoneOffset.UTC);
        return String.format("%04d-%02d-%02d %02d", t.getYear(), t.getMonthValue(), t.getDayOfMonth(), t.getHour());
    }

    /**
     * Pre-filter chained to the source: keeps pickups only and projects them to (epoch hour, zone, trip). It keeps no
     * state and aggregates nothing, so the guard downstream sees, and can set aside, every record on its own.
     */
    static final class Project extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
            implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Long>> {
        private transient Tuple3<Long, Long, Long> out;
        private transient StreamRecord<Tuple3<Long, Long, Long>> rec;

        @Override
        public void open() throws Exception {
            super.open();
            out = new Tuple3<>();
            rec = new StreamRecord<>(out);
        }

        @Override
        public void processElement(StreamRecord<RowData> r) throws Exception {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PICKUP) {
                return;
            }
            RowData p = e.getRow(Plumbing.PICKUP_ROW, 4);
            out.f0 = Math.floorDiv(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond(), HOUR_MS);
            out.f1 = p.isNullAt(Plumbing.P_PU_ZONE) ? NULL_ZONE : p.getLong(Plumbing.P_PU_ZONE);
            out.f2 = p.isNullAt(Plumbing.P_TRIP) ? NULL_TRIP : p.getLong(Plumbing.P_TRIP);
            rec.replace(out, r.getTimestamp());
            output.collect(rec);
        }
    }

    /** One live hour's counters on one subtask. */
    static final class Hour {
        final long[] dense = new long[DENSE];
        final HashMap<Long, Long> other = new HashMap<>();
        /** Zones whose count changed since the last emission. */
        final boolean[] denseDirty = new boolean[DENSE];
        final java.util.HashSet<Long> otherDirty = new java.util.HashSet<>();
        final StringData name;

        Hour(long hour) {
            name = StringData.fromString(hourString(hour));
        }

        long get(long zone) {
            if (zone >= 0 && zone < DENSE) {
                return dense[(int) zone];
            }
            Long c = other.get(zone);
            return c == null ? 0 : c;
        }

        void set(long zone, long c) {
            if (zone >= 0 && zone < DENSE) {
                dense[(int) zone] = c;
            } else {
                other.put(zone, c);
            }
        }

        /** Marks the zone dirty; true if it was not dirty yet. */
        boolean markDirty(long zone) {
            if (zone >= 0 && zone < DENSE) {
                boolean was = denseDirty[(int) zone];
                denseDirty[(int) zone] = true;
                return !was;
            }
            return otherDirty.add(zone);
        }

        void clearDirty(long zone) {
            if (zone >= 0 && zone < DENSE) {
                denseDirty[(int) zone] = false;
            } else {
                otherDirty.remove(zone);
            }
        }
    }

    /**
     * COUNT(*) per (hour, pu_zone), keyed by zone. Entries in OwnedState: (part = epoch hour, id = zone) -> count;
     * (part = GUARD, id = 0) -> the last closed hour, in every key group of the subtask.
     */
    static final class Count extends AbstractStreamOperator<RowData>
            implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData>, BoundedOneInput {
        private static final long GUARD = Long.MAX_VALUE;
        private transient HashMap<Long, Hour> live;
        /** Hours up to this one are closed and evicted (bounded_disorder guard). */
        private transient long closedUpTo;
        private transient long restoredClosed;
        private transient OwnedState st;
        /** Keys changed since the last emission: their hours and zones, emitted before every checkpoint barrier. */
        private transient java.util.ArrayList<Hour> dirtyHours;
        private transient long[] dirtyZones;
        private transient int dirtyCount;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            live = new HashMap<>();
            dirtyHours = new java.util.ArrayList<>();
            dirtyZones = new long[1024];
            dirtyCount = 0;
            closedUpTo = Long.MIN_VALUE;
            restoredClosed = Long.MAX_VALUE;
            st = OwnedState.create(this, "counts", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    if (part == GUARD) {
                        out.writeLong(closedUpTo);
                        return closedUpTo != Long.MIN_VALUE;
                    }
                    Hour h = live.get(part);
                    if (h == null) {
                        return false;
                    }
                    long c = h.get(id);
                    if (c == 0) {
                        return false;
                    }
                    out.writeLong(c);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    long v = in.readLong();
                    if (part == GUARD) {
                        // all subtasks close at the same (aligned) watermark; min never stops a valid record
                        restoredClosed = Math.min(restoredClosed, v);
                        return;
                    }
                    live.computeIfAbsent(part, Hour::new).set(id, v);
                }
            });
            if (restoredClosed != Long.MAX_VALUE) {
                closedUpTo = restoredClosed;
            }
        }

        @Override
        public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) throws Exception {
            Tuple3<Long, Long, Long> p = r.getValue();
            long hour = p.f0, zone = p.f1;
            if (hour <= closedUpTo) {
                throw new IllegalStateException("guard: bd: pickup trip " + (p.f2 == NULL_TRIP ? null : p.f2)
                    + " of hour " + hourString(hour) + " zone " + zone
                    + " arrived after the watermark closed that hour (bounded_disorder violated)");
            }
            Hour h = live.get(hour);
            if (h == null) {
                h = new Hour(hour);
                live.put(hour, h);
            }
            long c = h.get(zone) + 1;
            h.set(zone, c);
            st.changed(hour, zone);
            if (h.markDirty(zone)) {
                if (dirtyCount == dirtyZones.length) {
                    dirtyZones = java.util.Arrays.copyOf(dirtyZones, 2 * dirtyCount);
                }
                dirtyHours.add(h);
                dirtyZones[dirtyCount++] = zone;
            }
        }

        /** Emits the current count of every key changed since the last emission (upsert: the last row wins). */
        private void emitDirty() {
            for (int i = 0; i < dirtyCount; i++) {
                Hour h = dirtyHours.get(i);
                long zone = dirtyZones[i];
                h.clearDirty(zone);
                output.collect(new StreamRecord<>(
                    GenericRowData.of(h.name, zone == NULL_ZONE ? null : zone, h.get(zone))));
            }
            dirtyHours.clear();
            dirtyCount = 0;
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            emitDirty();
        }

        @Override
        public void endInput() {
            emitDirty();
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            long wm = mark.getTimestamp();
            // hour h is final once wm >= (h + 1) * HOUR_MS - 1; it is evicted RETAIN_MS later
            long closable = wm == Long.MAX_VALUE ? Long.MAX_VALUE - 1
                : wm < Long.MIN_VALUE / 2 ? Long.MIN_VALUE : Math.floorDiv(wm + 1 - RETAIN_MS, HOUR_MS) - 1;
            if (closable > closedUpTo) {
                emitDirty();
                Iterator<Map.Entry<Long, Hour>> it = live.entrySet().iterator();
                while (it.hasNext()) {
                    long hour = it.next().getKey();
                    if (hour <= closable) {
                        it.remove();
                        st.dropPart(hour);
                    }
                }
                closedUpTo = closable;
                KeyGroupRange kgs = st.keyGroups();
                for (int kg = kgs.getStartKeyGroup(); kg <= kgs.getEndKeyGroup(); kg++) {
                    st.changedIn(kg, GUARD, 0);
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
