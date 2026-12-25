// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

import java.util.ArrayList;
import java.util.Map;

/**
 * Pre-aggregation before the shuffle, chained to the source: drops dropoffs, counts pickups per (hour, zone). Holds
 * no state across a barrier (flushed in prepareSnapshotPreBarrier), and flushes before forwarding every watermark,
 * so downstream sees every partial before the watermark that passes it. Flushes after FLUSH_EVERY records too.
 */
final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
    implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Long>>, BoundedOneInput {
    private static final int FLUSH_EVERY = 1 << 20;

    private transient ArrayList<Pages> pages;
    private transient Pages last;
    private transient int pending;
    private transient Tuple3<Long, Long, Long> out;
    private transient StreamRecord<Tuple3<Long, Long, Long>> rec;

    @Override
    public void open() throws Exception {
        super.open();
        pages = new ArrayList<>();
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
        long hour = Math.floorDiv(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond(), T5Job.HOUR_MS);
        long zone = p.isNullAt(Plumbing.P_PU_ZONE) ? T5Job.NULL_ZONE : p.getLong(Plumbing.P_PU_ZONE);
        Pages pg = last;
        if (pg == null || pg.hour != hour) {
            pg = null;
            for (int i = 0; i < pages.size(); i++) {
                if (pages.get(i).hour == hour) {
                    pg = pages.get(i);
                    break;
                }
            }
            if (pg == null) {
                pg = new Pages(hour);
                pages.add(pg);
            }
            last = pg;
        }
        pg.add(zone, 1, false);
        if (++pending >= FLUSH_EVERY) {
            flush();
        }
    }

    private void flush() {
        for (int i = 0; i < pages.size(); i++) {
            Pages pg = pages.get(i);
            out.f0 = pg.hour;
            for (int z = 0; z < T5Job.DENSE; z++) {
                if (pg.cnt[z] != 0) {
                    out.f1 = (long) z;
                    out.f2 = pg.cnt[z];
                    output.collect(rec);
                }
            }
            if (pg.over != null) {
                for (Map.Entry<Long, long[]> en : pg.over.entrySet()) {
                    out.f1 = en.getKey();
                    out.f2 = en.getValue()[0];
                    output.collect(rec);
                }
            }
        }
        pages.clear();
        last = null;
        pending = 0;
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        if (pending > 0) {
            flush();
        }
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        if (pending > 0) {
            flush();
        }
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void endInput() {
        if (pending > 0) {
            flush();
        }
    }
}
