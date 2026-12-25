// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

import java.util.Arrays;

/**
 * Chained to the source: keeps bids only, projects them to (auction, 2 s slice) and pre-counts them in a mini-batch
 * table. Emits {auction, sliceStart, count}. Flushed before every watermark, before every checkpoint barrier, at end
 * of input and when the table is full, so it holds no state across a barrier and records reach the count operator
 * ahead of the watermark that follows them.
 */
final class PreAgg extends AbstractStreamOperator<long[]>
    implements OneInputStreamOperator<RowData, long[]>, BoundedOneInput {
    private static final int CAP = 1 << 15;
    private static final int MASK = CAP * 2 - 1;
    private transient long[] ka;
    private transient long[] ks;
    private transient int[] cnt;
    private transient int[] used;
    private transient int n;
    private transient StreamRecord<long[]> out;

    @Override
    public void open() throws Exception {
        super.open();
        ka = new long[CAP * 2];
        ks = new long[CAP * 2];
        cnt = new int[CAP * 2];
        used = new int[CAP];
        out = new StreamRecord<>(null);
    }

    @Override
    public void processElement(StreamRecord<RowData> r) throws Exception {
        RowData e = r.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
            return;
        }
        RowData b = e.getRow(Plumbing.BID_ROW, 7);
        long a = b.getLong(Plumbing.B_AUCTION);
        long s = Math.floorDiv(b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond(), 2000L) * 2000L;
        long h = (a * 0x9E3779B97F4A7C15L) ^ (s * 0xC2B2AE3D27D4EB4FL);
        int i = (int) (h ^ (h >>> 29)) & MASK;
        while (true) {
            if (cnt[i] == 0) {
                ka[i] = a;
                ks[i] = s;
                cnt[i] = 1;
                used[n++] = i;
                if (n == CAP) {
                    flush();
                }
                return;
            }
            if (ka[i] == a && ks[i] == s) {
                cnt[i]++;
                return;
            }
            i = (i + 1) & MASK;
        }
    }

    private void flush() {
        for (int j = 0; j < n; j++) {
            int i = used[j];
            output.collect(out.replace(new long[] {ka[i], ks[i], cnt[i]}));
            cnt[i] = 0;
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

    @Override
    public void endInput() {
        flush();
    }
}
