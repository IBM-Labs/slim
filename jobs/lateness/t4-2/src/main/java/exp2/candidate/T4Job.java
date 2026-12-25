// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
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
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * Trace t4 (see t4.sql): pickups per (day, pu_zone), upsert keyed by (day, pu_zone).
 *
 * <p>source -> PreAgg (chained; drops dropoffs, partial counts per (epochDay, zone), flushed on every watermark,
 * barrier and end of input) -> keyBy(day, zone) -> Count (heap pages per open day: dense long[266] by zone plus a
 * fallback map, checkpointed through OwnedState; upserts emitted on every watermark and barrier; a day's page is
 * dropped once the watermark passes the day's end). Guard no_late_records: a partial for a day already dropped
 * (the watermark has passed its end) stops the job.
 */
public final class T4Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"day", "pu_zone", "pickups"},
        new LogicalType[] {Plumbing.varchar(), new BigIntType(), new BigIntType()});

    /** Upsert key of OUT (a method: a static array would be a mutable static field). */
    static String[] key() {
        return new String[] {"day", "pu_zone"};
    }

    static final long DAY_MS = 86_400_000L;
    static final int DENSE = 266;
    /** Zone of a pickup with a null pu_zone. */
    static final long NULL_ZONE = Long.MIN_VALUE;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        TypeInformation<Tuple3<Long, Long, Long>> pt = TypeInformation.of(new TypeHint<Tuple3<Long, Long, Long>>() {});
        DataStream<RowData> rows = events
            .transform("preagg", pt, new PreAgg())
            .keyBy(t -> t.f0 * 1_000_003L + t.f1, org.apache.flink.api.common.typeinfo.Types.LONG)
            .transform("count", InternalTypeInfo.of(OUT), new Count());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** One open day's counts: dense by zone, fallback map for other zone ids. */
    static final class Page {
        final long day;
        final long[] dense = new long[DENSE];
        HashMap<Long, long[]> other;
        // emission bookkeeping (Count only)
        final boolean[] dirty = new boolean[DENSE];
        final int[] dirtyList = new int[DENSE];
        int nDirty;
        HashMap<Long, Boolean> otherDirty;
        StringData str;

        Page(long day) {
            this.day = day;
        }

        long[] otherCell(long zone) {
            if (other == null) {
                other = new HashMap<>();
            }
            return other.computeIfAbsent(zone, z -> new long[1]);
        }

        long get(long zone) {
            if (zone >= 0 && zone < DENSE) {
                return dense[(int) zone];
            }
            if (other == null) {
                return 0;
            }
            long[] c = other.get(zone);
            return c == null ? 0 : c[0];
        }
    }

    /** Pre-aggregation before the shuffle, chained to the source. No state: flushed before every barrier. */
    static final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
        implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Long>>, BoundedOneInput {
        private transient HashMap<Long, Page> pages;
        private transient Page last;
        private transient int pending;
        private transient StreamRecord<Tuple3<Long, Long, Long>> outRec;

        @Override
        public void open() throws Exception {
            super.open();
            pages = new HashMap<>();
            outRec = new StreamRecord<>(new Tuple3<>());
        }

        @Override
        public void processElement(StreamRecord<RowData> r) throws Exception {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PICKUP) {
                return;
            }
            RowData p = e.getRow(Plumbing.PICKUP_ROW, 4);
            long day = Math.floorDiv(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond(), DAY_MS);
            long zone = p.isNullAt(Plumbing.P_PU_ZONE) ? NULL_ZONE : p.getLong(Plumbing.P_PU_ZONE);
            Page pg = last;
            if (pg == null || pg.day != day) {
                pg = pages.get(day);
                if (pg == null) {
                    pg = new Page(day);
                    pages.put(day, pg);
                }
                last = pg;
            }
            if (zone >= 0 && zone < DENSE) {
                pg.dense[(int) zone]++;
            } else {
                pg.otherCell(zone)[0]++;
            }
            if (++pending >= 1 << 20) {
                flush();
            }
        }

        private void emit(long day, long zone, long n) {
            Tuple3<Long, Long, Long> t = new Tuple3<>(day, zone, n);
            output.collect(outRec.replace(t));
        }

        private void flush() {
            if (pending == 0) {
                return;
            }
            for (Page pg : pages.values()) {
                for (int z = 0; z < DENSE; z++) {
                    if (pg.dense[z] != 0) {
                        emit(pg.day, z, pg.dense[z]);
                    }
                }
                if (pg.other != null) {
                    for (Map.Entry<Long, long[]> en : pg.other.entrySet()) {
                        emit(pg.day, en.getKey(), en.getValue()[0]);
                    }
                }
            }
            pages.clear();
            last = null;
            pending = 0;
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

        @Override
        public void finish() throws Exception {
            flush();
            super.finish();
        }
    }

    /** The keyed count: open-day pages on the heap, checkpointed through OwnedState (part = epoch day, id = zone). */
    static final class Count extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData>, BoundedOneInput {
        private transient HashMap<Long, Page> pages;
        private transient ArrayList<Page> dirtyPages;
        private transient OwnedState st;
        private transient long wm;
        private transient GenericRowData row;
        private transient StreamRecord<RowData> outRec;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            pages = new HashMap<>();
            dirtyPages = new ArrayList<>();
            wm = Long.MIN_VALUE;
            row = new GenericRowData(3);
            outRec = new StreamRecord<>(row);
            st = OwnedState.create(this, "counts", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                    Page pg = pages.get(part);
                    if (pg == null) {
                        return false;
                    }
                    long c = pg.get(id);
                    if (c == 0) {
                        return false;
                    }
                    out.writeLong(c);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    long c = in.readLong();
                    Page pg = page(part);
                    if (id >= 0 && id < DENSE) {
                        pg.dense[(int) id] = c;
                    } else {
                        pg.otherCell(id)[0] = c;
                    }
                }
            });
        }

        private Page page(long day) {
            Page pg = pages.get(day);
            if (pg == null) {
                pg = new Page(day);
                pages.put(day, pg);
            }
            return pg;
        }

        @Override
        public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) throws Exception {
            Tuple3<Long, Long, Long> t = r.getValue();
            long day = t.f0;
            long zone = t.f1;
            long n = t.f2;
            Page pg = pages.get(day);
            if (pg == null) {
                // the day's last on-time record has an event time of (day + 1) * DAY_MS - 1
                if ((day + 1) * DAY_MS - 1 <= wm) {
                    throw new IllegalStateException("guard: no_late_records: pickup of day "
                        + LocalDate.ofEpochDay(day) + " zone " + zone + " arrived at watermark " + wm
                        + ", after the day was closed and evicted");
                }
                pg = page(day);
            }
            if (pg.nDirty == 0 && pg.otherDirty == null) {
                dirtyPages.add(pg);
            }
            if (zone >= 0 && zone < DENSE) {
                int z = (int) zone;
                pg.dense[z] += n;
                if (!pg.dirty[z]) {
                    pg.dirty[z] = true;
                    pg.dirtyList[pg.nDirty++] = z;
                }
            } else {
                pg.otherCell(zone)[0] += n;
                if (pg.otherDirty == null) {
                    pg.otherDirty = new HashMap<>();
                }
                pg.otherDirty.put(zone, Boolean.TRUE);
            }
            st.changed(day, zone);
        }

        private void emitRow(Page pg, long zone, long c) {
            if (pg.str == null) {
                pg.str = StringData.fromString(LocalDate.ofEpochDay(pg.day).toString());
            }
            row.setField(0, pg.str);
            row.setField(1, zone == NULL_ZONE ? null : zone);
            row.setField(2, c);
            output.collect(outRec.replace(row));
        }

        private void emitDirty() {
            for (Page pg : dirtyPages) {
                for (int i = 0; i < pg.nDirty; i++) {
                    int z = pg.dirtyList[i];
                    pg.dirty[z] = false;
                    emitRow(pg, z, pg.dense[z]);
                }
                pg.nDirty = 0;
                if (pg.otherDirty != null) {
                    for (Long z : pg.otherDirty.keySet()) {
                        emitRow(pg, z, pg.get(z));
                    }
                    pg.otherDirty = null;
                }
            }
            dirtyPages.clear();
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            emitDirty();
            wm = mark.getTimestamp();
            Iterator<Page> it = pages.values().iterator();
            while (it.hasNext()) {
                Page pg = it.next();
                if ((pg.day + 1) * DAY_MS - 1 <= wm) {
                    it.remove();
                    st.dropPart(pg.day);
                }
            }
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            emitDirty();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void endInput() {
            emitDirty();
        }
    }
}
