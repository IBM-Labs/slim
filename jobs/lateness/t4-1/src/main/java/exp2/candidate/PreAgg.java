// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

import java.util.HashMap;
import java.util.Map;

/**
 * Pre-aggregation before the shuffle, chained to the source: keeps pickups only, projected to (epoch day, zone),
 * summed in a buffer. The buffer is flushed before every watermark goes downstream (so a partial count always
 * precedes the watermark that could close its day), before every checkpoint barrier and at end of input, so it needs
 * no state.
 */
public final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
    implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Long>>, BoundedOneInput {

    /** Zones 0..DENSE-1 of the current day go to a dense array; anything else to the fallback map. */
    private static final int DENSE = 512;

    private transient long curDay;
    private transient long[] cur;
    private transient int[] touched;
    private transient int nTouched;
    /** (day, zone) -> count for other days and zones outside the dense range. */
    private transient HashMap<Long, HashMap<Long, Long>> other;
    private transient Tuple3<Long, Long, Long> out;
    private transient StreamRecord<Tuple3<Long, Long, Long>> rec;

    @Override
    public void open() throws Exception {
        super.open();
        curDay = Long.MIN_VALUE;
        cur = new long[DENSE];
        touched = new int[DENSE];
        other = new HashMap<>();
        out = new Tuple3<>();
        rec = new StreamRecord<>(out);
    }

    @Override
    public void processElement(StreamRecord<RowData> r) {
        RowData e = r.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PICKUP) {
            return;
        }
        RowData p = e.getRow(Plumbing.PICKUP_ROW, 4);
        long day = Math.floorDiv(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond(), T4Job.DAY_MS);
        long zone = p.isNullAt(Plumbing.P_PU_ZONE) ? T4Job.NULL_ZONE : p.getLong(Plumbing.P_PU_ZONE);
        if (day != curDay && nTouched == 0) {
            curDay = day;
        }
        if (day == curDay && zone >= 0 && zone < DENSE) {
            int z = (int) zone;
            if (cur[z]++ == 0) {
                touched[nTouched++] = z;
            }
        } else {
            other.computeIfAbsent(day, k -> new HashMap<>()).merge(zone, 1L, Long::sum);
        }
    }

    private void flush() {
        for (int i = 0; i < nTouched; i++) {
            int z = touched[i];
            emit(curDay, z, cur[z]);
            cur[z] = 0;
        }
        nTouched = 0;
        if (!other.isEmpty()) {
            for (Map.Entry<Long, HashMap<Long, Long>> d : other.entrySet()) {
                for (Map.Entry<Long, Long> z : d.getValue().entrySet()) {
                    emit(d.getKey(), z.getKey(), z.getValue());
                }
            }
            other.clear();
        }
    }

    private void emit(long day, long zone, long n) {
        out.f0 = day;
        out.f1 = zone;
        out.f2 = n;
        output.collect(rec);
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
