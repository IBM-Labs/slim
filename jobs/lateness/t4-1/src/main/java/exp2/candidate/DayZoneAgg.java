// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.TreeMap;

/**
 * COUNT(*) per (day, pu_zone) (the Stage-3 summary: one long per key), keyed by a pure function of (day, zone).
 *
 * <p>Layout (Stage 4): per subtask a sorted map epoch day -> {@link Page}, a dense long[] indexed by zone with a
 * fallback map for zones outside it; OwnedState entries (part = epoch day, id = zone) -> count, in the key group of
 * the entry's key. Changed rows are emitted (upsert) before every barrier, when their day closes, and at end of input.
 * A day closes when the watermark passes its last millisecond: its pending rows are emitted, its page is dropped
 * (dropPart). Guard no_late_records: a partial count for a closed day (only a record at or behind the watermark can
 * produce one) stops the job. The last closed day is an OwnedState entry (GUARD_PART, 0) in every key group, so the
 * guard survives a restore.
 */
public final class DayZoneAgg extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData>, BoundedOneInput {

    private static final int DENSE = 512;
    private static final long GUARD_PART = Long.MIN_VALUE;

    /** One open day's counters. */
    static final class Page {
        final long day;
        final StringData dayStr;
        final long[] dense = new long[DENSE];
        final boolean[] dirty = new boolean[DENSE];
        final int[] dirtyList = new int[DENSE];
        int nDirty;
        final HashMap<Long, Long> other = new HashMap<>();
        final HashSet<Long> otherDirty = new HashSet<>();

        Page(long day) {
            this.day = day;
            this.dayStr = StringData.fromString(LocalDate.ofEpochDay(day).toString());
        }

        long get(long zone) {
            if (zone >= 0 && zone < DENSE) {
                return dense[(int) zone];
            }
            Long v = other.get(zone);
            return v == null ? 0 : v;
        }

        void put(long zone, long n) {
            if (zone >= 0 && zone < DENSE) {
                dense[(int) zone] = n;
            } else {
                other.put(zone, n);
            }
        }

        void add(long zone, long n) {
            if (zone >= 0 && zone < DENSE) {
                int z = (int) zone;
                dense[z] += n;
                if (!dirty[z]) {
                    dirty[z] = true;
                    dirtyList[nDirty++] = z;
                }
            } else {
                other.merge(zone, n, Long::sum);
                otherDirty.add(zone);
            }
        }
    }

    private transient TreeMap<Long, Page> pages;
    private transient Page last;
    private transient long closedThrough;
    private transient KeyGroupRange range;
    private transient OwnedState st;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        pages = new TreeMap<>();
        closedThrough = Long.MIN_VALUE;
        st = OwnedState.create(this, "counts", new OwnedState.Codec() {
            @Override
            public boolean write(int keyGroup, long part, long id, DataOutputView out) throws IOException {
                if (part == GUARD_PART) {
                    out.writeLong(closedThrough);
                    return true;
                }
                Page p = pages.get(part);
                long n = p == null ? 0 : p.get(id);
                if (n == 0) {
                    return false;
                }
                out.writeLong(n);
                return true;
            }

            @Override
            public void read(int keyGroup, long part, long id, DataInputView in) throws IOException {
                long v = in.readLong();
                if (part == GUARD_PART) {
                    closedThrough = Math.max(closedThrough, v);
                } else {
                    pages.computeIfAbsent(part, Page::new).put(id, v);
                }
            }
        });
        range = st.keyGroups();
        // A restored page of a day the restored guard already closed cannot exist (it was dropped before).
        pages.headMap(closedThrough, true).clear();
    }

    @Override
    public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) {
        Tuple3<Long, Long, Long> d = r.getValue();
        long day = d.f0;
        long zone = d.f1;
        if (day <= closedThrough) {
            throw new IllegalStateException("guard: no_late_records: pickup of day " + LocalDate.ofEpochDay(day)
                + " (zone " + zone + ") arrived after the watermark passed the end of that day");
        }
        Page p = last;
        if (p == null || p.day != day) {
            p = pages.get(day);
            if (p == null) {
                p = new Page(day);
                pages.put(day, p);
            }
            last = p;
        }
        p.add(zone, d.f2);
        st.changed(day, zone);
    }

    private void emit(Page p) {
        for (int i = 0; i < p.nDirty; i++) {
            int z = p.dirtyList[i];
            p.dirty[z] = false;
            row(p, z, p.dense[z]);
        }
        p.nDirty = 0;
        if (!p.otherDirty.isEmpty()) {
            for (long z : p.otherDirty) {
                row(p, z, p.other.get(z));
            }
            p.otherDirty.clear();
        }
    }

    private void row(Page p, long zone, long n) {
        output.collect(new StreamRecord<>(
            GenericRowData.of(p.dayStr, zone == T4Job.NULL_ZONE ? null : zone, n)));
    }

    private void emitAll() {
        for (Page p : pages.values()) {
            emit(p);
        }
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long wm = mark.getTimestamp();
        long closed = wm == Long.MAX_VALUE ? Long.MAX_VALUE : Math.floorDiv(wm + 1, T4Job.DAY_MS) - 1;
        if (closed > closedThrough) {
            ArrayList<Long> drop = new ArrayList<>();
            for (Map.Entry<Long, Page> e : pages.headMap(closed, true).entrySet()) {
                emit(e.getValue());
                drop.add(e.getKey());
            }
            for (long day : drop) {
                pages.remove(day);
                st.dropPart(day);
            }
            last = null;
            closedThrough = closed;
            for (int kg = range.getStartKeyGroup(); kg <= range.getEndKeyGroup(); kg++) {
                st.changedIn(kg, GUARD_PART, 0);
            }
        }
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        emitAll();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }

    @Override
    public void endInput() {
        emitAll();
    }
}
