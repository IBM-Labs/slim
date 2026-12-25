// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

/**
 * Chained to the source: keeps bids only, projects the bidder and pre-aggregates partial counts per bidder
 * (COUNT is a sum of partials, Stage 3's merge). Flushed on every watermark, before every checkpoint barrier,
 * when the table gets large, and at end of input; so it holds no state across a checkpoint.
 */
final class PreAgg extends AbstractStreamOperator<Tuple2<Long, Long>>
        implements OneInputStreamOperator<RowData, Tuple2<Long, Long>>, BoundedOneInput {
    private static final int MAX_KEYS = 1 << 15;
    private transient LongLongMap m;
    private transient Tuple2<Long, Long> out;
    private transient StreamRecord<Tuple2<Long, Long>> rec;

    @Override
    public void open() throws Exception {
        super.open();
        m = new LongLongMap(MAX_KEYS * 2);
        out = new Tuple2<>();
        rec = new StreamRecord<>(out);
    }

    @Override
    public void processElement(StreamRecord<RowData> r) throws Exception {
        RowData e = r.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
            return;
        }
        m.add(e.getRow(Plumbing.BID_ROW, 7).getLong(Plumbing.B_BIDDER), 1);
        if (m.size >= MAX_KEYS) {
            flush();
        }
    }

    private void flush() {
        if (m.size == 0) {
            return;
        }
        long[] k = m.keys, v = m.vals;
        for (int i = 0; i < k.length; i++) {
            if (k[i] != LongLongMap.EMPTY) {
                out.f0 = k[i];
                out.f1 = v[i];
                output.collect(rec);
            }
        }
        m.clear();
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
