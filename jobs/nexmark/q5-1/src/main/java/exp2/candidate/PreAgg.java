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
 * Chained to the source: keeps bids only, projected to (auction, 2 s slice), and pre-aggregates them into partial
 * counts. The buffer is flushed before every watermark is forwarded (so downstream sees each partial between the
 * same watermarks as its bids), before every checkpoint barrier, at end of input, and when it gets large. No state.
 */
final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Integer>>
        implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Integer>>, BoundedOneInput {
    static final long SLICE = 2000;
    private static final int MAX_BUFFERED = 1 << 16;

    private transient Map<Long, LongIntMap> slices;
    private transient long lastSlice;
    private transient LongIntMap last;
    private transient int buffered;
    private transient long lastAuction;
    private transient int lastSlot = -1;
    private transient StreamRecord<Tuple3<Long, Long, Integer>> out;

    @Override
    public void open() throws Exception {
        super.open();
        slices = new HashMap<>();
        lastSlice = Long.MIN_VALUE;
        out = new StreamRecord<>(null);
    }

    @Override
    public void processElement(StreamRecord<RowData> r) throws Exception {
        RowData e = r.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) return;
        RowData b = e.getRow(Plumbing.BID_ROW, 7);
        long auction = b.getLong(Plumbing.B_AUCTION);
        long s = Math.floorDiv(b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond(), SLICE);
        if (s == lastSlice && auction == lastAuction && lastSlot >= 0) {
            last.vals[lastSlot]++;
            return;
        }
        if (s != lastSlice || last == null) {
            last = slices.get(s);
            if (last == null) {
                last = new LongIntMap(4096);
                slices.put(s, last);
            }
            lastSlice = s;
        }
        int before = last.size;
        lastSlot = last.addSlot(auction, 1);
        lastAuction = auction;
        if (last.size != before && ++buffered >= MAX_BUFFERED) flush();
    }

    private void flush() {
        if (buffered == 0) return;
        for (Map.Entry<Long, LongIntMap> en : slices.entrySet()) {
            Long s = en.getKey();
            LongIntMap m = en.getValue();
            long[] k = m.keys;
            int[] v = m.vals;
            for (int i = 0; i < k.length; i++) {
                if (k[i] != LongIntMap.EMPTY) {
                    output.collect(out.replace(new Tuple3<>(k[i], s, v[i])));
                }
            }
        }
        slices.clear();
        last = null;
        lastSlice = Long.MIN_VALUE;
        lastSlot = -1;
        buffered = 0;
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
