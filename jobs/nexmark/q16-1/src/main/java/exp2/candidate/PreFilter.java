// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;


/**
 * Chained to the source, before the shuffle: keeps bids only, projects them, and drops the ids a recent record of this
 * subtask already sent with the same (or a covering) rank mask; their bids are only counted, per (channel, day, rank),
 * and flushed on every watermark, before every barrier and at end of input. Holds no state across checkpoints.
 */
final class PreFilter extends AbstractStreamOperator<B16> implements OneInputStreamOperator<RowData, B16>, BoundedOneInput {
    private static final int BITS = 13, SIZE = 1 << BITS, MASK = SIZE - 1;
    private transient int[] cCh;
    private transient long[] cDay, cId;
    private transient byte[] cMask;
    /** pending counts of coded channels, by code; channels without a code are never cached */
    private transient Pend[] pend;
    private transient int[] pendCodes;
    private transient int nPend;
    private transient boolean anyPend;
    private transient B16 out;
    private transient StreamRecord<B16> rec;

    static final class Pend {
        long day, maxTs = Long.MIN_VALUE;
        final long[] n = new long[4];
        Pend next;
    }

    @Override
    public void open() throws Exception {
        super.open();
        cCh = new int[2 * SIZE];
        java.util.Arrays.fill(cCh, -1);
        cDay = new long[2 * SIZE];
        cId = new long[2 * SIZE];
        cMask = new byte[2 * SIZE];
        pend = new Pend[1 << 14];
        pendCodes = new int[64];
        out = new B16();
        rec = new StreamRecord<>(out);
    }

    /** true if (channel, day, kind, id) was already sent with all bits of add */
    private boolean seen(int ch, long day, int kind, long id, int add) {
        if (ch < 0) {
            return false;
        }
        long h = (id * 0x9E3779B97F4A7C15L) ^ (ch * 0xC2B2AE3D27D4EB4FL) ^ day;
        int i = (kind << BITS) | (int) ((h ^ (h >>> 29)) & MASK);
        if (cId[i] == id && cDay[i] == day && cCh[i] == ch) {
            int m = cMask[i];
            if ((m | add) == m) {
                return true;
            }
            cMask[i] = (byte) (m | add);
            return false;
        }
        cCh[i] = ch;
        cDay[i] = day;
        cId[i] = id;
        cMask[i] = (byte) add;
        return false;
    }

    @Override
    public void processElement(StreamRecord<RowData> r) {
        RowData e = r.getValue();
        if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
            return;
        }
        RowData b = e.getRow(Plumbing.BID_ROW, 7);
        String chs = b.getString(Plumbing.B_CHANNEL).toString();
        int ch = Chan.code(chs);
        long ts = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        long day = Math.floorDiv(ts, 86_400_000L);
        int rank = 0;
        if (!b.isNullAt(Plumbing.B_PRICE)) {
            long p = b.getLong(Plumbing.B_PRICE);
            rank = p < 10_000 ? 1 : p < 1_000_000 ? 2 : 3;
        }
        int add = rank == 0 ? 1 : 1 | (1 << rank);
        int flags = rank << 2;
        long bidder = 0, auction = 0;
        if (!b.isNullAt(Plumbing.B_BIDDER)) {
            bidder = b.getLong(Plumbing.B_BIDDER);
            if (!seen(ch, day, 0, bidder, add)) {
                flags |= 1;
            }
        }
        if (!b.isNullAt(Plumbing.B_AUCTION)) {
            auction = b.getLong(Plumbing.B_AUCTION);
            if (!seen(ch, day, 1, auction, add)) {
                flags |= 2;
            }
        }
        if ((flags & 3) == 0 && ch >= 0) {
            if (ch >= pend.length) {
                pend = java.util.Arrays.copyOf(pend, Math.max(ch + 1, 2 * pend.length));
            }
            Pend p = pend[ch];
            Pend q = p;
            while (q != null && q.day != day) {
                q = q.next;
            }
            if (q == null) {
                q = new Pend();
                q.day = day;
                q.next = p;
                if (p == null) {
                    if (nPend == pendCodes.length) {
                        pendCodes = java.util.Arrays.copyOf(pendCodes, 2 * nPend);
                    }
                    pendCodes[nPend++] = ch;
                }
                pend[ch] = q;
            }
            q.n[rank]++;
            if (ts > q.maxTs) {
                q.maxTs = ts;
            }
            anyPend = true;
            return;
        }
        out.ck = Chan.route(chs, ch);
        out.channel = ch < 0 ? chs : null;
        out.ts = ts;
        out.flags = flags;
        out.bidder = bidder;
        out.auction = auction;
        out.n = 1;
        output.collect(rec);
    }

    private void flush() {
        if (!anyPend) {
            return;
        }
        for (int j = 0; j < nPend; j++) {
            int ch = pendCodes[j];
            Pend first = pend[ch];
            pend[ch] = null;
            for (Pend q = first; q != null; q = q.next) {
                for (int rank = 0; rank < 4; rank++) {
                    if (q.n[rank] != 0) {
                        out.ck = ch;
                        out.channel = null;
                        out.ts = q.maxTs;
                        out.flags = rank << 2;
                        out.bidder = 0;
                        out.auction = 0;
                        out.n = q.n[rank];
                        output.collect(rec);
                    }
                }
            }
        }
        nPend = 0;
        anyPend = false;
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
