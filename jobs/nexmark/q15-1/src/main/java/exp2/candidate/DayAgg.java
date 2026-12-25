// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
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

/**
 * The q15 aggregate, keyed by day (days since epoch). Stage-3 summary: four bid counters and a 4-bit filter mask per
 * distinct bidder and auction. Stage-4 layout: masks in paged nibble bitmaps (4,096 ids per 2 KB page, entry
 * (day*4 + 0|1, id >> 12)), counters in entry (day*4 + 2, 0), retired days in entry (RETIRED, day). A day is retired
 * (final row emitted, parts dropped) once the watermark passes its end; a later record of it fails the bd guard.
 */
final class DayAgg extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Msg, RowData>, BoundedOneInput {
    static final long DAY_MS = PreFilter.DAY_MS;
    static final long RETIRED = Long.MIN_VALUE;
    private static final int PAGE_BITS = 12, PAGE_BYTES = 1 << (PAGE_BITS - 1);

    static final class Day {
        final int day;
        final long[] cnt = new long[4];
        final long[] dc = new long[8];
        final HashMap<Long, byte[]>[] pages;
        boolean dirty;

        @SuppressWarnings("unchecked")
        Day(int day) {
            this.day = day;
            pages = new HashMap[] {new HashMap<Long, byte[]>(), new HashMap<Long, byte[]>()};
        }
    }

    private transient HashMap<Integer, Day> days;
    private transient HashSet<Integer> retired;
    private transient OwnedState st;
    private transient long wm;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        days = new HashMap<>();
        retired = new HashSet<>();
        wm = Long.MIN_VALUE;
        st = OwnedState.create(this, "q15", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                if (part == RETIRED) {
                    return retired.contains((int) id);
                }
                Day d = days.get((int) Math.floorDiv(part, 4));
                if (d == null) {
                    return false;
                }
                int k = (int) Math.floorMod(part, 4);
                if (k == 2) {
                    for (long c : d.cnt) out.writeLong(c);
                    for (long c : d.dc) out.writeLong(c);
                    return true;
                }
                byte[] p = d.pages[k].get(id);
                if (p == null) {
                    return false;
                }
                out.write(p);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == RETIRED) {
                    retired.add((int) id);
                    return;
                }
                int day = (int) Math.floorDiv(part, 4);
                Day d = days.computeIfAbsent(day, Day::new);
                int k = (int) Math.floorMod(part, 4);
                if (k == 2) {
                    for (int i = 0; i < 4; i++) d.cnt[i] = in.readLong();
                    for (int i = 0; i < 8; i++) d.dc[i] = in.readLong();
                    d.dirty = true;
                } else {
                    byte[] p = new byte[PAGE_BYTES];
                    in.readFully(p);
                    d.pages[k].put(id, p);
                }
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Msg> element) throws Exception {
        Msg m = element.getValue();
        int day = m.day;
        if (retired.contains(day) || (day + 1) * DAY_MS - 1 <= wm) {
            throw new IllegalStateException("guard: bd: record of day " + LocalDate.ofEpochDay(day)
                + " arrived after the watermark " + wm + " passed the day's end");
        }
        Day d = days.get(day);
        if (d == null) {
            d = new Day(day);
            days.put(day, d);
        }
        long base = day * 4L;
        if (m.c0 != 0) {
            d.cnt[0] += m.c0; d.cnt[1] += m.c1; d.cnt[2] += m.c2; d.cnt[3] += m.c3;
            st.changed(base + 2, 0);
            d.dirty = true;
        }
        long[] ids = m.ids;
        byte[] bits = m.bits;
        boolean any = false;
        long lastPid = Long.MIN_VALUE;
        int lastK = -1;
        byte[] p = null;
        for (int j = 0; j < m.n; j++) {
            long id = ids[j];
            int k = bits[j] >> 4;
            long pid = id >> PAGE_BITS;
            if (pid != lastPid || k != lastK || p == null) {
                p = d.pages[k].get(pid);
                if (p == null) {
                    p = new byte[PAGE_BYTES];
                    d.pages[k].put(pid, p);
                }
                lastPid = pid;
                lastK = k;
            }
            int off = (int) (id & ((1 << PAGE_BITS) - 1));
            int sh = (off & 1) << 2;
            int old = (p[off >> 1] >> sh) & 0xF;
            int nb = bits[j] & 0xF & ~old;
            if (nb == 0) {
                continue;
            }
            p[off >> 1] = (byte) (p[off >> 1] | (nb << sh));
            for (int i = 0; i < 4; i++) {
                if ((nb & (1 << i)) != 0) d.dc[k * 4 + i]++;
            }
            st.changed(base + k, pid);
            any = true;
        }
        if (any) {
            st.changed(base + 2, 0);
            d.dirty = true;
        }
    }

    private void emit(Day d) {
        GenericRowData r = new GenericRowData(13);
        r.setField(0, StringData.fromString(LocalDate.ofEpochDay(d.day).toString()));
        for (int i = 0; i < 4; i++) r.setField(1 + i, d.cnt[i]);
        for (int i = 0; i < 8; i++) r.setField(5 + i, d.dc[i]);
        output.collect(new StreamRecord<>(r));
        d.dirty = false;
    }

    private void emitDirty() {
        for (Day d : days.values()) {
            if (d.dirty) emit(d);
        }
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        wm = Math.max(wm, mark.getTimestamp());
        ArrayList<Day> closed = null;
        for (Day d : days.values()) {
            if ((d.day + 1) * DAY_MS - 1 <= wm) {
                if (closed == null) closed = new ArrayList<>();
                closed.add(d);
            }
        }
        if (closed != null) {
            for (Day d : closed) {
                emit(d);
                days.remove(d.day);
                retired.add(d.day);
                int kg = st.keyGroupOf(d.day);
                long base = d.day * 4L;
                st.dropPartIn(kg, base);
                st.dropPartIn(kg, base + 1);
                st.dropPartIn(kg, base + 2);
                st.changedIn(kg, RETIRED, d.day);
            }
        }
        emitDirty();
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
    public void endInput() throws Exception {
        emitDirty();
    }
}
