// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

/**
 * Pre-filter before the shuffle, chained to the source: keeps bids only, projected to BidRec, and coalesces them per
 * (bidder, auction) with the dedup's own merge (later dateTime wins, ties: later arrival). Holds nothing across a
 * checkpoint: it flushes before the barrier, before every watermark, at CAP distinct keys and at end of input.
 */
public final class Coalesce extends AbstractStreamOperator<BidRec>
        implements OneInputStreamOperator<RowData, BidRec>, BoundedOneInput {

    private static final int CAP = 4096, SLOTS = 8192, MASK = SLOTS - 1;

    private transient long[] b, a;
    private transient BidRec[] v;
    private transient int[] used;
    private transient int n;
    private transient StreamRecord<BidRec> out;

    @Override
    public void open() throws Exception {
        super.open();
        b = new long[SLOTS];
        a = new long[SLOTS];
        v = new BidRec[SLOTS];
        used = new int[CAP];
        out = new StreamRecord<>(null);
    }

    @Override
    public void processElement(StreamRecord<RowData> rec) throws Exception {
        RowData e = rec.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) return;
        RowData r = e.getRow(Plumbing.BID_ROW, 7);
        long bidder = r.getLong(Plumbing.B_BIDDER), auction = r.getLong(Plumbing.B_AUCTION);
        long dt = r.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        int i = (int) ((BidRec.key(bidder, auction) * 0xC2B2AE3D27D4EB4FL) >>> 40) & MASK;
        BidRec x;
        while (true) {
            x = v[i];
            if (x == null || x.auction == Long.MIN_VALUE) {
                if (x == null) v[i] = x = new BidRec();
                b[i] = bidder;
                a[i] = auction;
                used[n++] = i;
                break;
            }
            if (b[i] == bidder && a[i] == auction) {
                if (dt < x.dateTime) return;
                break;
            }
            i = (i + 1) & MASK;
        }
        x.auction = auction;
        x.bidder = bidder;
        x.dateTime = dt;
        x.price = r.getLong(Plumbing.B_PRICE);
        x.chUrl = r.getString(Plumbing.B_CHANNEL).toString() + '\u0000' + r.getString(Plumbing.B_URL).toString();
        x.extra = r.getString(Plumbing.B_EXTRA).toBytes();
        x.extraLen = x.extra.length;
        if (n == CAP) flush();
    }

    private void flush() {
        for (int k = 0; k < n; k++) {
            BidRec x = v[used[k]];
            output.collect(out.replace(x));
            x.auction = Long.MIN_VALUE; // free slot (reused by any key)
        }
        n = 0;
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        flush();
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        super.prepareSnapshotPreBarrier(checkpointId);
        flush();
    }

    @Override
    public void endInput() throws Exception {
        flush();
    }

    @Override
    public void finish() throws Exception {
        flush();
        super.finish();
    }
}
