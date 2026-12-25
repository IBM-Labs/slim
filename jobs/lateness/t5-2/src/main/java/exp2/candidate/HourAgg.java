// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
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
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * COUNT(*) per (hour, pu_zone), keyed by the pair. Heap pages hour -> counts by zone, checkpointed through OwnedState
 * as entries (part = hour, id = zone) -> count. Emits the changed counts before every barrier (upsert: the last row
 * of a key is the answer) and the final counts when the watermark passes the hour's end, then evicts the hour.
 *
 * <p>Guard pickups_in_order (bounded_disorder): a partial count for an hour already evicted (hour end at or behind
 * the current watermark) stops the job. A late pickup of an hour still open is counted exactly.
 */
final class HourAgg extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<Tuple3<Long, Long, Long>, RowData>, BoundedOneInput {

    private transient TreeMap<Long, Pages> pages;
    private transient OwnedState st;
    private transient long watermark = Long.MIN_VALUE;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        pages = new TreeMap<>();
        watermark = Long.MIN_VALUE;
        st = OwnedState.create(this, "counts", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                Pages pg = pages.get(part);
                long c = pg == null ? 0 : pg.get(id);
                if (c == 0) {
                    return false;
                }
                out.writeLong(c);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                pages.computeIfAbsent(part, Pages::new).add(id, in.readLong(), false);
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Tuple3<Long, Long, Long>> r) {
        Tuple3<Long, Long, Long> t = r.getValue();
        long hour = t.f0;
        if (endOf(hour) <= watermark) {
            throw new IllegalStateException("guard: pickups_in_order: pickup of hour " + Pages.hourString(hour)
                + " zone " + t.f1 + " arrived after the watermark " + watermark + " passed the hour's end");
        }
        pages.computeIfAbsent(hour, Pages::new).add(t.f1, t.f2, true);
        st.changed(hour, t.f1);
    }

    private static long endOf(long hour) {
        return hour >= Long.MAX_VALUE / T5Job.HOUR_MS ? Long.MAX_VALUE : (hour + 1) * T5Job.HOUR_MS;
    }

    private void emit(Pages pg, boolean all) {
        StringData h = null;
        for (int z = 0; z < T5Job.DENSE; z++) {
            if (pg.cnt[z] != 0 && (all || pg.dirty[z])) {
                if (h == null) {
                    h = StringData.fromString(Pages.hourString(pg.hour));
                }
                output.collect(new StreamRecord<>(GenericRowData.of(h, (long) z, pg.cnt[z])));
                pg.dirty[z] = false;
            }
        }
        if (pg.over != null) {
            for (Map.Entry<Long, long[]> en : pg.over.entrySet()) {
                long[] e = en.getValue();
                if (e[0] != 0 && (all || e[1] != 0)) {
                    if (h == null) {
                        h = StringData.fromString(Pages.hourString(pg.hour));
                    }
                    long zone = en.getKey();
                    output.collect(new StreamRecord<>(GenericRowData.of(h,
                        zone == T5Job.NULL_ZONE ? null : zone, e[0])));
                    e[1] = 0;
                }
            }
        }
        pg.anyDirty = false;
    }

    private void emitChanged() {
        for (Pages pg : pages.values()) {
            if (pg.anyDirty) {
                emit(pg, false);
            }
        }
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        watermark = mark.getTimestamp();
        Iterator<Map.Entry<Long, Pages>> it = pages.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Long, Pages> en = it.next();
            if (endOf(en.getKey()) > watermark) {
                break;
            }
            // Final counts: emit every count (restored ones may not have been emitted by this attempt).
            emit(en.getValue(), true);
            it.remove();
            st.dropPart(en.getKey());
        }
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        emitChanged();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void snapshotState(StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        st.snapshot();
    }

    @Override
    public void endInput() {
        emitChanged();
    }
}
