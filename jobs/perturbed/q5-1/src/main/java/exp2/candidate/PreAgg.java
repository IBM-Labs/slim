// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

/**
 * Chained to the source: keeps bids only, projected to (auction, 2 s slice), and pre-aggregates the
 * slice counts. Flushed on every watermark, before every checkpoint barrier, at a size limit and at
 * end of input, so it holds no state across a checkpoint.
 */
final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Integer>>
        implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Integer>>, BoundedOneInput {
    static final long SLICE = 2000;
    private static final int LIMIT = 1 << 14;

    private transient SliceMap buf;
    private transient Tuple3<Long, Long, Integer> out;
    private transient StreamRecord<Tuple3<Long, Long, Integer>> rec;

    @Override
    public void open() throws Exception {
        super.open();
        buf = new SliceMap(LIMIT * 2);
        out = new Tuple3<>();
        rec = new StreamRecord<>(out);
    }

    @Override
    public void processElement(StreamRecord<RowData> r) throws Exception {
        RowData e = r.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
            return;
        }
        RowData b = e.getRow(Plumbing.BID_ROW, 7);
        long ts = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        buf.add(Math.floorDiv(ts, SLICE) * SLICE, b.getLong(Plumbing.B_AUCTION), 1);
        if (buf.size >= LIMIT) {
            flush();
        }
    }

    private void flush() {
        if (buf.size == 0) {
            return;
        }
        int[] c = buf.cnt;
        for (int i = 0; i < c.length; i++) {
            if (c[i] != 0) {
                out.f0 = buf.au[i];
                out.f1 = buf.sl[i];
                out.f2 = c[i];
                output.collect(rec);
            }
        }
        buf.clear();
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
