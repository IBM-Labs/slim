// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;

/**
 * Pre-filter chained to the source (Op A's partial per window, with shard = source subtask): keeps, per window end,
 * the local max and the bids at it, plus the boundary bids (t == window end) not below that window's local max.
 * Everything else can never equal its window's MAX. Holds no checkpointed state: it flushes on the watermark passing
 * a window's end, before every checkpoint barrier, on a record count, and at end of input.
 * Guard of bid_bounded_disorder: a bid at or behind this subtask's watermark stops the job.
 */
public final class PreAgg extends AbstractStreamOperator<Cand>
    implements OneInputStreamOperator<RowData, Cand>, BoundedOneInput {

    static final long W = 10_000;
    private static final int MAX_BUFFERED = 10_000;

    private static final class Acc {
        long max = Long.MIN_VALUE;
        final ArrayList<Cand> atMax = new ArrayList<>(2);
        final ArrayList<Cand> boundary = new ArrayList<>(1);
    }

    private transient HashMap<Long, Acc> accs;
    private transient long wm;
    private transient int buffered;
    /** The window of the last bid (bids of a split come in event-time order): skips the map lookup. */
    private transient long lastWend;
    private transient Acc lastAcc;

    @Override
    public void open() throws Exception {
        super.open();
        accs = new HashMap<>();
        wm = Long.MIN_VALUE;
    }

    private Acc acc(long wend) {
        if (wend == lastWend && lastAcc != null) {
            return lastAcc;
        }
        Acc a = accs.get(wend);
        if (a == null) {
            a = new Acc();
            accs.put(wend, a);
        }
        lastWend = wend;
        lastAcc = a;
        return a;
    }

    @Override
    public void processElement(StreamRecord<RowData> r) throws Exception {
        RowData e = r.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
            return;
        }
        RowData b = e.getRow(Plumbing.BID_ROW, 7);
        long t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        if (t <= wm) {
            throw new IllegalStateException("guard: bid_bounded_disorder: bid at " + t
                + " at or behind the watermark " + wm);
        }
        long price = b.getLong(Plumbing.B_PRICE);
        long wend = Math.floorDiv(t, W) * W + W;
        Acc a = acc(wend);
        boolean keepWin = price >= a.max;
        boolean isBoundary = Math.floorMod(t, W) == 0;
        Acc bAcc = isBoundary ? accs.computeIfAbsent(t, k -> new Acc()) : null;
        boolean keepBnd = isBoundary && price >= bAcc.max;
        if (!keepWin && !keepBnd) {
            return;
        }
        long auction = b.getLong(Plumbing.B_AUCTION);
        long bidder = b.getLong(Plumbing.B_BIDDER);
        StringData x = b.isNullAt(Plumbing.B_EXTRA) ? null : b.getString(Plumbing.B_EXTRA);
        String extra = x == null ? null : x.toString();
        if (keepWin) {
            if (price > a.max) {
                a.max = price;
                buffered -= a.atMax.size();
                a.atMax.clear();
                buffered -= a.boundary.size();
                a.boundary.removeIf(c -> c.price < price);
                buffered += a.boundary.size();
            }
            a.atMax.add(new Cand(wend, 0, auction, bidder, price, t, extra));
            buffered++;
        }
        if (keepBnd) {
            bAcc.boundary.add(new Cand(t, 1, auction, bidder, price, t, extra));
            buffered++;
        }
        if (buffered > MAX_BUFFERED) {
            flush(Long.MAX_VALUE);
        }
    }

    /** Emits and removes every window with end - 1 <= upTo. */
    private void flush(long upTo) {
        Iterator<java.util.Map.Entry<Long, Acc>> it = accs.entrySet().iterator();
        while (it.hasNext()) {
            java.util.Map.Entry<Long, Acc> en = it.next();
            if (en.getKey() - 1 <= upTo) {
                Acc a = en.getValue();
                for (Cand c : a.atMax) {
                    output.collect(new StreamRecord<>(c));
                }
                for (Cand c : a.boundary) {
                    if (c.price >= a.max) {
                        output.collect(new StreamRecord<>(c));
                    }
                }
                it.remove();
                if (a == lastAcc) {
                    lastAcc = null;
                }
            }
        }
        if (upTo == Long.MAX_VALUE) {
            buffered = 0;
        } else {
            buffered = 0;
            for (Acc a : accs.values()) {
                buffered += a.atMax.size() + a.boundary.size();
            }
        }
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        if (mark.getTimestamp() > wm) {
            wm = mark.getTimestamp();
        }
        flush(mark.getTimestamp());
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush(Long.MAX_VALUE);
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void endInput() {
        flush(Long.MAX_VALUE);
    }
}
