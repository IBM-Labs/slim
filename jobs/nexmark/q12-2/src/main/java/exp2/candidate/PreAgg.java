// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

/**
 * Chained to the source: keeps bids only, projects them to the bidder, and counts them per bidder for the current
 * 10 s processing-time window (the window the SQL's Calc stamps with PROCTIME()). Partial counts (bidder, count,
 * window start) go downstream at the window's end, before every checkpoint barrier and at end of input, so the
 * operator holds no state across a checkpoint.
 */
final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
    implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Long>>, BoundedOneInput {

    static final long WINDOW = 10_000L;
    static final long FLUSH = 1_000L;
    private static final int MAX_ENTRIES = 1 << 20;
    private transient LongLongMap counts;
    private transient long window;
    /** The split's current hot bidder makes most bids: a run of the same bidder is counted here, not in the map. */
    private transient long runKey;
    private transient long runCount;
    private transient StreamRecord<Tuple3<Long, Long, Long>> out;

    @Override
    public void open() throws Exception {
        super.open();
        counts = new LongLongMap(1 << 16);
        out = new StreamRecord<>(null);
        startWindow(getProcessingTimeService().getCurrentProcessingTime());
    }

    /** Flushes every FLUSH ms of processing time (as the stock plan's 2 s mini-batch) and at each window end. */
    private void startWindow(long now) {
        window = now - Math.floorMod(now, WINDOW);
        long next = Math.min(window + WINDOW, now - Math.floorMod(now, FLUSH) + FLUSH);
        getProcessingTimeService().registerTimer(next, t -> {
            flush();
            startWindow(Math.max(t, getProcessingTimeService().getCurrentProcessingTime()));
        });
    }

    @Override
    public void processElement(StreamRecord<RowData> r) {
        RowData e = r.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) return;
        long bidder = e.getRow(Plumbing.BID_ROW, 7).getLong(Plumbing.B_BIDDER);
        if (bidder == runKey) {
            runCount++;
            return;
        }
        if (runCount > 0) counts.add(runKey, runCount);
        runKey = bidder;
        runCount = 1;
        if (counts.size > MAX_ENTRIES) flush();
    }

    private void flush() {
        if (runCount > 0) {
            counts.add(runKey, runCount);
            runCount = 0;
        }
        if (counts.size == 0) return;
        long[] k = counts.keys, v = counts.vals;
        Long w = window;
        for (int i = 0; i < k.length; i++) {
            if (!counts.isEmptyKey(i)) {
                out.replace(new Tuple3<>(k[i], v[i], w));
                output.collect(out);
            }
        }
        counts.clear();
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
