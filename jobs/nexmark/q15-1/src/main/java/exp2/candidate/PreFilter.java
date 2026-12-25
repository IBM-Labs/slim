// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

/**
 * Chained to the source, before the shuffle. Projects a bid to (day, bidder, auction, rank bit), drops (day, id, bit)
 * triples this subtask already forwarded (a direct-mapped cache: performance only, a miss just forwards), and sums
 * the bid counters per day, flushed on every watermark, before every barrier, at end of input and every FLUSH bids.
 * It holds no state that results depend on: everything it suppressed was forwarded before the last barrier.
 */
final class PreFilter extends AbstractStreamOperator<Msg> implements OneInputStreamOperator<RowData, Msg>, BoundedOneInput {
    static final long DAY_MS = 86_400_000L;
    private static final int BITS = 16, SIZE = 1 << BITS, MASK = SIZE - 1, FLUSH = 1 << 16, BATCH = 4096;

    /** Direct-mapped caches per kind (0 bidder, 1 auction): id and (day << 4 | mask bits forwarded); meta 0 = empty. */
    private transient long[][] ids;
    private transient int[][] meta;
    /** The last id seen per kind, and its slot: the hot bidder or auction of the split. */
    private transient long[] lastId;
    private transient int[] lastSlot;
    private transient Msg out;
    private transient StreamRecord<Msg> rec;
    private transient int curDay;
    private transient boolean have;
    private transient long c0, c1, c2, c3;
    private transient int pending;

    @Override
    public void open() throws Exception {
        super.open();
        ids = new long[][] {new long[SIZE], new long[SIZE]};
        meta = new int[][] {new int[SIZE], new int[SIZE]};
        lastId = new long[2];
        lastSlot = new int[] {-1, -1};
        out = new Msg();
        out.ids = new long[BATCH];
        out.bits = new byte[BATCH];
        rec = new StreamRecord<>(out);
    }

    private static int slot(long id) {
        long h = id * 0x9E3779B97F4A7C15L;
        return (int) (h >>> (64 - BITS)) & MASK;
    }

    @Override
    public void processElement(StreamRecord<RowData> element) throws Exception {
        RowData e = element.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
            return;
        }
        RowData b = e.getRow(Plumbing.BID_ROW, 7);
        int day = (int) Math.floorDiv(b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond(), DAY_MS);
        if (!have || day != curDay) {
            flush();
            curDay = day;
            have = true;
        }
        int bits = 1;
        c0++;
        if (!b.isNullAt(Plumbing.B_PRICE)) {
            long p = b.getLong(Plumbing.B_PRICE);
            if (p < 10_000) { bits |= 2; c1++; } else if (p < 1_000_000) { bits |= 4; c2++; } else { bits |= 8; c3++; }
        }
        if (!b.isNullAt(Plumbing.B_BIDDER)) {
            see(0, b.getLong(Plumbing.B_BIDDER), day, bits);
        }
        if (!b.isNullAt(Plumbing.B_AUCTION)) {
            see(1, b.getLong(Plumbing.B_AUCTION), day, bits);
        }
        if (++pending >= FLUSH) {
            flush();
        }
    }

    private void see(int kind, long id, int day, int bits) {
        int s = lastSlot[kind];
        if (s < 0 || lastId[kind] != id) {
            s = slot(id);
            lastId[kind] = id;
            lastSlot[kind] = s;
        }
        long[] ks = ids[kind];
        int[] ms = meta[kind];
        int m = ms[s];
        if (m != 0 && ks[s] == id && (m >>> 4) == day) {
            int nb = bits & ~m & 0xF;
            if (nb != 0) {
                ms[s] = m | nb;
                emitId(kind, id, nb);
            }
        } else {
            ks[s] = id;
            ms[s] = (day << 4) | bits;
            emitId(kind, id, bits);
        }
    }

    /** Bit 4 of the stored bits marks an auction id. */
    private void emitId(int kind, long id, int bits) {
        int i = out.n++;
        out.ids[i] = id;
        out.bits[i] = (byte) (bits | (kind << 4));
        if (out.n == BATCH) {
            flush();
        }
    }

    private void flush() {
        pending = 0;
        if (c0 == 0 && out.n == 0) {
            return;
        }
        out.day = curDay;
        out.c0 = c0; out.c1 = c1; out.c2 = c2; out.c3 = c3;
        output.collect(rec);
        c0 = c1 = c2 = c3 = 0;
        out.n = 0;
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
    public void endInput() throws Exception {
        flush();
    }
}
