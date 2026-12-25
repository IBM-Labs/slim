// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * The join, keyed by price (Stage-4 layout): bids live in OwnedState entries (part = start of the window whose row
 * they can match, id = price) -> the list of bids; a bid exactly on a window boundary is in two parts (its own window
 * and the previous one, BETWEEN being inclusive). Window rows: (part = wend - 10 s, id = maxprice) -> count, in their
 * own OwnedState. A row emits every bid of its (part, price); a bid emits once per row already held. Both parts are
 * dropped once the watermark passes wend: from then on an on-time bid has t > wend and cannot match.
 *
 * <p>Guard (bid_disorder): a bid whose window was already retired (its candidate wend at or behind the retired
 * horizon, so t <= watermark) stops the job. The horizon is checkpointed per key group (part = META).
 */
final class Q7Join extends AbstractStreamOperator<RowData>
    implements TwoInputStreamOperator<Tuple5<Long, Long, Long, Long, String>, Tuple2<Long, Long>, RowData> {

    private static final long W = Q7Job.W;
    private static final long META = Long.MIN_VALUE;

    private transient HashMap<Long, HashMap<Long, ArrayList<Tuple5<Long, Long, Long, Long, String>>>> bids;
    private transient HashMap<Long, HashMap<Long, int[]>> rows;
    private transient OwnedState bidSt;
    private transient OwnedState rowSt;
    private transient OwnedState metaSt;
    /** Every part with part + W <= retired has been dropped. */
    private transient long retired;
    private transient long wm;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        bids = new HashMap<>();
        rows = new HashMap<>();
        retired = Long.MIN_VALUE;
        wm = Long.MIN_VALUE;
        bidSt = OwnedState.create(this, "bids", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                HashMap<Long, ArrayList<Tuple5<Long, Long, Long, Long, String>>> m = bids.get(part);
                ArrayList<Tuple5<Long, Long, Long, Long, String>> l = m == null ? null : m.get(id);
                if (l == null) {
                    return false;
                }
                out.writeInt(l.size());
                for (Tuple5<Long, Long, Long, Long, String> b : l) {
                    out.writeLong(b.f0);
                    out.writeLong(b.f1);
                    out.writeLong(b.f3);
                    out.writeUTF(b.f4);
                }
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                int n = in.readInt();
                ArrayList<Tuple5<Long, Long, Long, Long, String>> l = new ArrayList<>(n);
                for (int i = 0; i < n; i++) {
                    long auction = in.readLong();
                    long bidder = in.readLong();
                    long t = in.readLong();
                    l.add(Tuple5.of(auction, bidder, id, t, in.readUTF()));
                }
                bids.computeIfAbsent(part, k -> new HashMap<>()).put(id, l);
            }
        });
        rowSt = OwnedState.create(this, "rows", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                HashMap<Long, int[]> m = rows.get(part);
                int[] c = m == null ? null : m.get(id);
                if (c == null) {
                    return false;
                }
                out.writeInt(c[0]);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                rows.computeIfAbsent(part, k -> new HashMap<>()).put(id, new int[] {in.readInt()});
            }
        });
        metaSt = OwnedState.create(this, "horizon", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                out.writeLong(retired);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                retired = Math.max(retired, in.readLong());
            }
        });
    }

    @Override
    public void processElement1(StreamRecord<Tuple5<Long, Long, Long, Long, String>> r) {
        Tuple5<Long, Long, Long, Long, String> in = r.getValue();
        long t = in.f3;
        long price = in.f2;
        long own = Math.floorDiv(t, W) * W;
        boolean boundary = t == own;
        long minEnd = boundary ? t : own + W;
        if (minEnd <= retired) {
            throw new IllegalStateException("guard: bid_disorder: bid at " + t + " (price " + price
                + ") arrived after the watermark " + wm + " retired its window ending " + minEnd);
        }
        // the record object may be reused by the network stack: keep a copy
        Tuple5<Long, Long, Long, Long, String> b = Tuple5.of(in.f0, in.f1, price, t, in.f4);
        add(own, price, b);
        if (boundary) {
            add(own - W, price, b);
        }
    }

    private void add(long part, long price, Tuple5<Long, Long, Long, Long, String> b) {
        HashMap<Long, int[]> rm = rows.get(part);
        int[] c = rm == null ? null : rm.get(price);
        if (c != null) {
            for (int i = 0; i < c[0]; i++) {
                emit(b);
            }
        }
        bids.computeIfAbsent(part, k -> new HashMap<>()).computeIfAbsent(price, k -> new ArrayList<>(2)).add(b);
        bidSt.changed(part, price);
    }

    @Override
    public void processElement2(StreamRecord<Tuple2<Long, Long>> r) {
        long max = r.getValue().f0;
        long part = r.getValue().f1 - W;
        if (part + W <= retired) {
            return; // cannot happen: a row is emitted before the watermark passes its end
        }
        rows.computeIfAbsent(part, k -> new HashMap<>()).computeIfAbsent(max, k -> new int[1])[0]++;
        rowSt.changed(part, max);
        HashMap<Long, ArrayList<Tuple5<Long, Long, Long, Long, String>>> bm = bids.get(part);
        ArrayList<Tuple5<Long, Long, Long, Long, String>> l = bm == null ? null : bm.get(max);
        if (l != null) {
            for (Tuple5<Long, Long, Long, Long, String> b : l) {
                emit(b);
            }
        }
    }

    private void emit(Tuple5<Long, Long, Long, Long, String> b) {
        GenericRowData o = new GenericRowData(5);
        o.setField(0, b.f0 == Q7Job.NULL_LONG ? null : b.f0);
        o.setField(1, b.f2); // q7.sql inserts B.price into the sink's bidder column
        o.setField(2, b.f1 == Q7Job.NULL_LONG ? null : b.f1);
        o.setField(3, TimestampData.fromEpochMillis(b.f3));
        o.setField(4, Q7Job.NULL_STR.equals(b.f4) ? null : StringData.fromString(b.f4));
        output.collect(new StreamRecord<>(o));
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        super.processWatermark(mark);
        wm = mark.getTimestamp();
        long horizon = wm == Long.MAX_VALUE ? Long.MAX_VALUE : Math.floorDiv(wm, W) * W;
        if (horizon <= retired) {
            return;
        }
        retire(bids, horizon, bidSt);
        retire(rows, horizon, rowSt);
        retired = horizon;
        int start = metaSt.keyGroups().getStartKeyGroup();
        int end = metaSt.keyGroups().getEndKeyGroup();
        for (int kg = start; kg <= end; kg++) {
            metaSt.changedIn(kg, META, 0);
        }
    }

    private static void retire(HashMap<Long, ?> m, long horizon, OwnedState st) {
        Iterator<? extends Map.Entry<Long, ?>> it = m.entrySet().iterator();
        while (it.hasNext()) {
            long part = it.next().getKey();
            if (part + W <= horizon || horizon == Long.MAX_VALUE) {
                it.remove();
                st.dropPart(part);
            }
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        bidSt.snapshot();
        rowSt.snapshot();
        metaSt.snapshot();
    }
}
