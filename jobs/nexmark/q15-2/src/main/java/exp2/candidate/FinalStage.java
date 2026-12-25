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
import java.util.List;
import java.util.Map;

/**
 * Final stage, keyed by day: the 12 counters per open day (OwnedState entry (0, day) -> long[12]) and the set of
 * retired days (entry (1, day), no value). Emits the upsert row of each changed day before every barrier, when the
 * day retires (watermark reaches its end) and at end of input. Guard bid_bounded_disorder: a delta for a retired day
 * means a bid at or behind the watermark that would change a retired day's row: the job stops.
 */
final class FinalStage extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Msg, RowData>, BoundedOneInput {
    private transient HashMap<Long, long[]> open;
    private transient HashSet<Long> retired;
    private transient HashSet<Long> dirty;
    private transient OwnedState st;
    private transient long wm;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        open = new HashMap<>();
        retired = new HashSet<>();
        dirty = new HashSet<>();
        wm = Long.MIN_VALUE;
        st = OwnedState.create(this, "days", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                if (part == 1) {
                    return retired.contains(id);
                }
                long[] c = open.get(id);
                if (c == null) return false;
                for (long x : c) o.writeLong(x);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == 1) {
                    retired.add(id);
                    return;
                }
                long[] c = new long[12];
                for (int i = 0; i < 12; i++) c[i] = in.readLong();
                open.put(id, c);
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Msg> r) {
        Msg m = r.getValue();
        long day = m.day;
        if (retired.contains(day)) {
            throw new IllegalStateException("guard: bid_bounded_disorder: a bid of day " + LocalDate.ofEpochDay(day)
                + " arrived after the watermark passed the day's end and the day was retired");
        }
        long[] c = open.computeIfAbsent(day, d -> new long[12]);
        for (int i = 0; i < 12; i++) c[i] += m.v[i];
        st.changed(0, day);
        dirty.add(day);
    }

    private void emit(long day, long[] c) {
        GenericRowData row = new GenericRowData(13);
        row.setField(0, StringData.fromString(LocalDate.ofEpochDay(day).toString()));
        for (int i = 0; i < 12; i++) row.setField(i + 1, c[i]);
        output.collect(new StreamRecord<>(row));
    }

    private void emitDirty() {
        for (long day : dirty) {
            long[] c = open.get(day);
            if (c != null) emit(day, c);
        }
        dirty.clear();
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        wm = mark.getTimestamp();
        List<Long> close = null;
        for (long day : open.keySet()) {
            if (Msg.dayEnd(day) <= wm) {
                if (close == null) close = new ArrayList<>();
                close.add(day);
            }
        }
        if (close != null) {
            for (long day : close) {
                long[] c = open.remove(day);
                if (dirty.remove(day)) emit(day, c);
                retired.add(day);
                int kg = st.keyGroupOf(day);
                st.changedIn(kg, 0, day);
                st.changedIn(kg, 1, day);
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
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }

    @Override
    public void endInput() {
        emitDirty();
    }
}
