// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

import java.util.HashMap;
import java.util.Map;

/**
 * Chained to the source. Keeps bids only, projects them to (day, bidder, auction, mask), counts bids per day
 * (flushed on every watermark, before every barrier and at end of input) and drops (day, id, mask) pairs that a
 * bounded direct-mapped page cache says were already sent; the rest go out in batches per (side, bucket). The cache is performance-only: a miss only re-sends a pair,
 * which the downstream OR absorbs, so it is not state.
 */
final class PreFilter extends AbstractStreamOperator<Msg> implements OneInputStreamOperator<RowData, Msg>, BoundedOneInput {
    /** Direct-mapped cache of nibble pages (4096 dense ids x 4-bit mask), tagged by (page number, day), per side. */
    private static final int PAGES = 256;

    private transient long[][] cPage;  // [side * PAGES + (pageNo & (PAGES - 1))]
    private transient long[] cTag;
    private transient long[] cDay;
    private transient long curDay;
    private transient long[] cur;
    private transient Map<Long, long[]> pending;
    private transient StreamRecord<Msg> out;
    /** Batches of packed (id << 4 | mask) per (side, bucket) of bufDay; sent as one message each. */
    private static final int BATCH = 1024;
    private transient long[][] buf;
    private transient int[] bufN;
    private transient long bufDay;

    @Override
    public void open() throws Exception {
        super.open();
        cPage = new long[2 * PAGES][256];
        cTag = new long[2 * PAGES];
        java.util.Arrays.fill(cTag, -1L);
        cDay = new long[2 * PAGES];
        pending = new HashMap<>();
        curDay = Long.MIN_VALUE;
        out = new StreamRecord<>(null);
        buf = new long[128][BATCH];
        bufN = new int[128];
        bufDay = Long.MIN_VALUE;
    }

    static int mask(RowData b) {
        if (b.isNullAt(Plumbing.B_PRICE)) {
            return 1;
        }
        long p = b.getLong(Plumbing.B_PRICE);
        return p < 10_000 ? 0b0011 : p < 1_000_000 ? 0b0101 : 0b1001;
    }

    @Override
    public void processElement(StreamRecord<RowData> r) {
        RowData e = r.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
            return;
        }
        RowData b = e.getRow(Plumbing.BID_ROW, 7);
        long t = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        long day = Math.floorDiv(t, Msg.DAY_MS);
        int m = mask(b);
        if (day != curDay) {
            curDay = day;
            cur = pending.computeIfAbsent(day, d -> new long[4]);
        }
        long[] c = cur;
        c[0]++;
        if ((m & 2) != 0) c[1]++;
        if ((m & 4) != 0) c[2]++;
        if ((m & 8) != 0) c[3]++;
        if (!b.isNullAt(Plumbing.B_BIDDER)) {
            see(0, day, b.getLong(Plumbing.B_BIDDER), m);
        }
        if (!b.isNullAt(Plumbing.B_AUCTION)) {
            see(1, day, b.getLong(Plumbing.B_AUCTION), m);
        }
    }

    private void see(int side, long day, long id, int m) {
        long pg = Msg.page(id);
        if (pg < 0) {
            output.collect(out.replace(Msg.ids(side, day, id, m)));
            return;
        }
        int s = side * PAGES + (int) (pg & (PAGES - 1));
        long[] p = cPage[s];
        if (cTag[s] != pg || cDay[s] != day) {
            cTag[s] = pg;
            cDay[s] = day;
            java.util.Arrays.fill(p, 0L);
        }
        int x = (int) ((id - Msg.DENSE_BASE) & 4095);
        int w = x >>> 4, sh = (x & 15) << 2;
        long old = p[w];
        if (((old >>> sh) & m) == m) {
            return;
        }
        p[w] = old | ((long) m << sh);
        if (day != bufDay) {
            flushBatches();
            bufDay = day;
        }
        int b = side * 64 + Msg.bucket(id);
        int n = bufN[b];
        buf[b][n++] = id << 4 | m;
        bufN[b] = n;
        if (n == BATCH) {
            sendBatch(b);
        }
    }

    private void sendBatch(int b) {
        Msg x = new Msg();
        x.kind = 4 + (b >>> 6);
        x.day = bufDay;
        x.id = b & 63;
        x.v = java.util.Arrays.copyOf(buf[b], bufN[b]);
        bufN[b] = 0;
        output.collect(out.replace(x));
    }

    private void flushBatches() {
        for (int b = 0; b < 128; b++) {
            if (bufN[b] > 0) {
                sendBatch(b);
            }
        }
    }

    private void flush() {
        flushBatches();
        if (pending.isEmpty()) {
            return;
        }
        for (Map.Entry<Long, long[]> en : pending.entrySet()) {
            output.collect(out.replace(Msg.counts(2, en.getKey(), en.getValue())));
        }
        pending.clear();
        curDay = Long.MIN_VALUE;
        cur = null;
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
