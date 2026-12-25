// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;


/**
 * Ablation rung r2a: SLIM's PreFilter (r2/PreFilter.java) without its pre-shuffle stage. Chained to the source, stateless: keeps
 * bids only and projects each to one {@link B16} (n = 1, both ids sent when present); no id cache, no pre-aggregated
 * counts.
 */
final class Project extends AbstractStreamOperator<B16> implements OneInputStreamOperator<RowData, B16> {
    private transient B16 out;
    private transient StreamRecord<B16> rec;

    @Override
    public void open() throws Exception {
        super.open();
        out = new B16();
        rec = new StreamRecord<>(out);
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
        int rank = 0;
        if (!b.isNullAt(Plumbing.B_PRICE)) {
            long p = b.getLong(Plumbing.B_PRICE);
            rank = p < 10_000 ? 1 : p < 1_000_000 ? 2 : 3;
        }
        int flags = rank << 2;
        long bidder = 0, auction = 0;
        if (!b.isNullAt(Plumbing.B_BIDDER)) {
            bidder = b.getLong(Plumbing.B_BIDDER);
            flags |= 1;
        }
        if (!b.isNullAt(Plumbing.B_AUCTION)) {
            auction = b.getLong(Plumbing.B_AUCTION);
            flags |= 2;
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
}
