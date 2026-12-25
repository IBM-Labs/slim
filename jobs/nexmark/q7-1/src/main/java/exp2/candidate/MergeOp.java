// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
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
 * Op B (class merge_window), keyed by window end: merges the partials into {max, bids at max, boundary bids}. When
 * the watermark reaches end - 1 (the window fires) it emits the q7 rows; it keeps the fired window's max until the
 * watermark reaches end (a boundary bid at t == end is on time until then), then retires the entry.
 * Guard of bid_bounded_disorder: a candidate of a window that has already fired (or a boundary bid of a retired
 * window) stops the job.
 */
public final class MergeOp extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Cand, RowData> {

    private static final class Win {
        long max = Long.MIN_VALUE;
        boolean fired;
        final ArrayList<Cand> atMax = new ArrayList<>(2);
        final ArrayList<Cand> boundary = new ArrayList<>(1);
    }

    private transient HashMap<Long, Win>[] perGroup;
    private transient int start;
    private transient OwnedState st;
    private transient long wm;

    @Override
    @SuppressWarnings("unchecked")
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        KeyGroupRange range = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
            getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        start = range.getStartKeyGroup();
        perGroup = new HashMap[range.getNumberOfKeyGroups()];
        for (int i = 0; i < perGroup.length; i++) {
            perGroup[i] = new HashMap<>();
        }
        wm = Long.MIN_VALUE;
        st = OwnedState.create(this, "windows", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                Win w = perGroup[kg - start].get(id);
                if (w == null) {
                    return false;
                }
                out.writeLong(w.max);
                out.writeBoolean(w.fired);
                writeList(out, w.atMax);
                writeList(out, w.boundary);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                Win w = new Win();
                w.max = in.readLong();
                w.fired = in.readBoolean();
                readList(in, w.atMax, id, 0);
                readList(in, w.boundary, id, 1);
                perGroup[kg - start].put(id, w);
            }
        });
    }

    private static void writeList(DataOutputView out, ArrayList<Cand> l) throws IOException {
        out.writeInt(l.size());
        for (Cand c : l) {
            out.writeLong(c.auction);
            out.writeLong(c.bidder);
            out.writeLong(c.price);
            out.writeLong(c.t);
            out.writeBoolean(c.extra != null);
            if (c.extra != null) {
                out.writeUTF(c.extra);
            }
        }
    }

    private static void readList(DataInputView in, ArrayList<Cand> l, long wend, int kind) throws IOException {
        int n = in.readInt();
        for (int i = 0; i < n; i++) {
            long auction = in.readLong();
            long bidder = in.readLong();
            long price = in.readLong();
            long t = in.readLong();
            String extra = in.readBoolean() ? in.readUTF() : null;
            l.add(new Cand(wend, kind, auction, bidder, price, t, extra));
        }
    }

    private void emit(Cand c) {
        // q7.sql inserts (auction, price, bidder, ...) into columns (auction, bidder, price, ...)
        output.collect(new StreamRecord<>(GenericRowData.of(c.auction, c.price, c.bidder,
            TimestampData.fromEpochMillis(c.t), c.extra == null ? null : StringData.fromString(c.extra))));
    }

    @Override
    public void processElement(StreamRecord<Cand> r) throws Exception {
        Cand c = r.getValue();
        long wend = c.wend;
        HashMap<Long, Win> m = perGroup[st.currentKeyGroup() - start];
        Win w = m.get(wend);
        if (c.kind == 0) {
            if (wend - 1 <= wm) {
                throw new IllegalStateException("guard: bid_bounded_disorder: bid at " + c.t
                    + " for window " + wend + " that fired at watermark " + wm);
            }
            if (w == null) {
                w = new Win();
                m.put(wend, w);
            }
            if (c.price > w.max) {
                w.max = c.price;
                w.atMax.clear();
                long mx = c.price;
                w.boundary.removeIf(b -> b.price < mx);
            }
            if (c.price == w.max) {
                w.atMax.add(copy(c));
            }
        } else {
            if (wend <= wm) {
                throw new IllegalStateException("guard: bid_bounded_disorder: boundary bid at " + c.t
                    + " behind the watermark " + wm);
            }
            if (w == null) {
                w = new Win();
                m.put(wend, w);
            }
            if (w.fired) {
                if (c.price == w.max) {
                    emit(c);
                }
                return;
            }
            if (c.price >= w.max) {
                w.boundary.add(copy(c));
            }
        }
        st.changed(0, wend);
    }

    private static Cand copy(Cand c) {
        return new Cand(c.wend, c.kind, c.auction, c.bidder, c.price, c.t, c.extra);
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long ts = mark.getTimestamp();
        if (ts > wm) {
            wm = ts;
            for (int g = 0; g < perGroup.length; g++) {
                Iterator<Map.Entry<Long, Win>> it = perGroup[g].entrySet().iterator();
                while (it.hasNext()) {
                    Map.Entry<Long, Win> en = it.next();
                    long wend = en.getKey();
                    Win w = en.getValue();
                    if (!w.fired && wend - 1 <= wm) {
                        if (w.max != Long.MIN_VALUE) {
                            for (Cand c : w.atMax) {
                                emit(c);
                            }
                            for (Cand c : w.boundary) {
                                if (c.price == w.max) {
                                    emit(c);
                                }
                            }
                        }
                        w.fired = true;
                        w.atMax.clear();
                        w.boundary.clear();
                        st.changedIn(g + start, 0, wend);
                    }
                    if (wend <= wm) {
                        it.remove();
                        st.changedIn(g + start, 0, wend);
                    }
                }
            }
        }
        super.processWatermark(mark);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }
}
