// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashSet;

/**
 * The aggregate (keyed by pu_zone): per zone (count, sum of non-null fares, non-null count). Changed zones are
 * emitted as upsert rows before every barrier and at end of input. OwnedState entries (0, zone).
 */
public final class AggOp extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<Part, RowData>, BoundedOneInput {

    private transient HashMap<Long, long[]> acc;
    private transient LinkedHashSet<Long> dirty;
    private transient OwnedState st;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        acc = new HashMap<>();
        dirty = new LinkedHashSet<>();
        st = OwnedState.create(this, "agg", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                long[] a = acc.get(id);
                if (a == null) return false;
                out.writeLong(a[0]);
                out.writeLong(a[1]);
                out.writeLong(a[2]);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                acc.put(id, new long[] {in.readLong(), in.readLong(), in.readLong()});
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Part> r) {
        Part p = r.getValue();
        long[] a = acc.computeIfAbsent(p.zone, k -> new long[3]);
        a[0] += p.count;
        a[1] += p.sum;
        a[2] += p.nonNull;
        st.changed(0, p.zone);
        dirty.add(p.zone);
    }

    private void flush() {
        for (long z : dirty) {
            long[] a = acc.get(z);
            GenericRowData row = new GenericRowData(3);
            row.setField(0, z == Ev.NULL ? null : z);
            row.setField(1, a[0]);
            row.setField(2, a[2] == 0 ? null : a[1]);
            output.collect(new StreamRecord<>(row));
        }
        dirty.clear();
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }

    @Override
    public void endInput() {
        flush();
    }
}
