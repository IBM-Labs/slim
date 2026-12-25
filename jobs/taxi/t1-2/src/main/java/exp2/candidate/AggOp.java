// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple4;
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

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashSet;

/**
 * The aggregate, keyed by pu_zone (NULL as JoinOp.NULL_ZONE): summary_agg's (n, total) per zone, with the count of
 * non-NULL fares to tell SUM's NULL apart. Dirty zones are emitted as upsert rows before every barrier and at end of
 * input.
 */
final class AggOp extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<Tuple4<Long, Long, Long, Long>, RowData>, BoundedOneInput {

    private transient long[] count, sum, nn;
    private transient boolean[] dirty;
    private transient HashMap<Long, long[]> fallback;
    private transient LinkedHashSet<Long> dirtyFallback;
    private transient int[] dirtyList;
    private transient int nDirty;
    private transient OwnedState st;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        count = new long[1024];
        sum = new long[1024];
        nn = new long[1024];
        dirty = new boolean[1024];
        dirtyList = new int[1024];
        fallback = new HashMap<>();
        dirtyFallback = new LinkedHashSet<>();
        st = OwnedState.create(this, "agg", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                long[] v = get(id, false);
                if (v == null) return false;
                out.writeLong(v[0]);
                out.writeLong(v[1]);
                out.writeLong(v[2]);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                long c = in.readLong(), s = in.readLong(), n = in.readLong();
                if (id >= 0 && id < 1024) {
                    count[(int) id] = c;
                    sum[(int) id] = s;
                    nn[(int) id] = n;
                } else {
                    fallback.put(id, new long[] {c, s, n});
                }
            }
        });
    }

    private long[] get(long zone, boolean create) {
        if (zone >= 0 && zone < 1024) {
            int z = (int) zone;
            return count[z] == 0 ? null : new long[] {count[z], sum[z], nn[z]};
        }
        return create ? fallback.computeIfAbsent(zone, k -> new long[3]) : fallback.get(zone);
    }

    @Override
    public void processElement(StreamRecord<Tuple4<Long, Long, Long, Long>> r) throws Exception {
        Tuple4<Long, Long, Long, Long> t = r.getValue();
        long zone = t.f0;
        if (zone >= 0 && zone < 1024) {
            int z = (int) zone;
            count[z] += t.f1;
            sum[z] += t.f2;
            nn[z] += t.f3;
            if (!dirty[z]) {
                dirty[z] = true;
                dirtyList[nDirty++] = z;
            }
        } else {
            long[] v = get(zone, true);
            v[0] += t.f1;
            v[1] += t.f2;
            v[2] += t.f3;
            dirtyFallback.add(zone);
        }
        st.changed(0, zone);
    }

    private void emit(long zone, long c, long s, long n) {
        GenericRowData row = new GenericRowData(3);
        row.setField(0, zone == JoinOp.NULL_ZONE ? null : zone);
        row.setField(1, c);
        row.setField(2, n == 0 ? null : s);
        output.collect(new StreamRecord<>(row));
    }

    private void flush() {
        for (int k = 0; k < nDirty; k++) {
            int z = dirtyList[k];
            emit(z, count[z], sum[z], nn[z]);
            dirty[z] = false;
        }
        nDirty = 0;
        for (long zone : dirtyFallback) {
            long[] v = fallback.get(zone);
            emit(zone, v[0], v[1], v[2]);
        }
        dirtyFallback.clear();
    }

    /** Pending output is also flushed on every watermark, so it never waits for a barrier or the end of input. */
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
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }

    @Override
    public void endInput() {
        flush();
    }
}
