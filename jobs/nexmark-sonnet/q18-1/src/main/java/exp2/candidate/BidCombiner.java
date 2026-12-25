// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;

import java.util.Arrays;

/**
 * Pre-filter chained to the source: keeps only bids and, per (bidder, auction), the winner of the dedup summary (the
 * greatest dateTime, ties to the latest arrival) among the records buffered since the last flush. Flushes on a
 * watermark (before it is forwarded), a checkpoint barrier, or when the buffer holds MAX entries. Holds no state:
 * everything is flushed before the barrier.
 */
public final class BidCombiner extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData> {
    private static final int CAP = 1 << 15, MASK = CAP - 1, MAX = 8192;

    private transient long[] bidder, auction, dt;
    private transient RowData[] rows;
    private transient int[] used;
    private transient int n;
    private transient StreamRecord<RowData> out;

    @Override
    public void open() throws Exception {
        super.open();
        bidder = new long[CAP];
        auction = new long[CAP];
        dt = new long[CAP];
        rows = new RowData[CAP];
        used = new int[MAX];
        out = new StreamRecord<>(null);
    }

    @Override
    public void processElement(StreamRecord<RowData> record) {
        RowData e = record.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
            return;
        }
        RowData b = e.getRow(Plumbing.BID_ROW, 7);
        long bd = b.getLong(Plumbing.B_BIDDER), au = b.getLong(Plumbing.B_AUCTION);
        long t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        int i = (int) (((bd * 0x9E3779B97F4A7C15L + au) * 0xC2B2AE3D27D4EB4FL) >>> 40) & MASK;
        while (rows[i] != null) {
            if (bidder[i] == bd && auction[i] == au) {
                if (t >= dt[i]) {
                    dt[i] = t;
                    rows[i] = copy(b);
                }
                return;
            }
            i = (i + 1) & MASK;
        }
        bidder[i] = bd;
        auction[i] = au;
        dt[i] = t;
        rows[i] = copy(b);
        used[n++] = i;
        if (n == MAX) {
            flush();
        }
    }

    private static RowData copy(RowData b) {
        if (b instanceof BinaryRowData bin) {
            return bin.copy();
        }
        GenericRowData g = new GenericRowData(7);
        g.setField(0, b.getLong(0));
        g.setField(1, b.getLong(1));
        g.setField(2, b.getLong(2));
        g.setField(3, b.getString(3));
        g.setField(4, b.getString(4));
        g.setField(5, b.getTimestamp(5, 3));
        g.setField(6, b.getString(6));
        return g;
    }

    private void flush() {
        for (int k = 0; k < n; k++) {
            int i = used[k];
            output.collect(out.replace(rows[i]));
            rows[i] = null;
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
        flush();
        super.prepareSnapshotPreBarrier(checkpointId);
    }
}
