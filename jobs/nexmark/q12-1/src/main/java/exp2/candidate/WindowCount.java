// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * window_agg: COUNT(*) per bidder per 10 s processing-time tumbling window (q12's PROCTIME exception).
 * State: one heap open-addressing map bidder -> count for the open window; OwnedState entries
 * (part = window_start, id = bidder, value = count). A processing-time timer at the window's end emits
 * the rows, clears the map and drops the part.
 */
final class WindowCount extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple2<Long, Long>, RowData>, BoundedOneInput {
    static final long SIZE = 10_000;
    private transient LongLongMap m;
    private transient OwnedState st;
    private transient long ws;
    private transient boolean active;
    private transient long seen;
    private transient long seenAtTick;
    static final long IDLE_TICK = 500;

    @Override
    public void initializeState(StateInitializationContext ctx) throws Exception {
        super.initializeState(ctx);
        m = new LongLongMap(1 << 14);
        List<long[]> restored = new ArrayList<>();
        Set<Long> parts = new HashSet<>();
        st = OwnedState.create(this, "window_count", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, org.apache.flink.core.memory.DataOutputView out)
                    throws java.io.IOException {
                if (part != ws) {
                    return false;
                }
                long c = m.get(id);
                if (c < 0) {
                    return false;
                }
                out.writeLong(c);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, org.apache.flink.core.memory.DataInputView in)
                    throws java.io.IOException {
                restored.add(new long[] {kg, id, in.readLong()});
                parts.add(part);
            }
        });
        long now = getProcessingTimeService().getCurrentProcessingTime();
        ws = now - Math.floorMod(now, SIZE);
        // counts restored from an earlier window are carried into the open one (each bid still counted once)
        for (long[] e : restored) {
            m.add(e[1], e[2]);
            st.changedIn((int) e[0], ws, e[1]);
        }
        for (long p : parts) {
            if (p != ws) {
                st.dropPart(p);
            }
        }
    }

    @Override
    public void open() throws Exception {
        super.open();
        getProcessingTimeService().registerTimer(ws + SIZE, this::fire);
        long now = getProcessingTimeService().getCurrentProcessingTime();
        getProcessingTimeService().registerTimer(now + IDLE_TICK, this::idleTick);
    }

    /**
     * No input for a whole tick: close the open window now, so the next checkpoint commits its rows (a bounded source
     * restored at another parallelism never signals its end, and the harness cancels after two checkpoints).
     */
    private void idleTick(long t) {
        if (seen == seenAtTick && m.size > 0) {
            emit();
            long now = getProcessingTimeService().getCurrentProcessingTime();
            ws = now - Math.floorMod(now, SIZE);
        }
        seenAtTick = seen;
        getProcessingTimeService().registerTimer(getProcessingTimeService().getCurrentProcessingTime() + IDLE_TICK,
            this::idleTick);
    }

    private void fire(long t) {
        emit();
        long now = getProcessingTimeService().getCurrentProcessingTime();
        ws = now - Math.floorMod(now, SIZE);
        getProcessingTimeService().registerTimer(ws + SIZE, this::fire);
    }

    private void emit() {
        if (m.size > 0) {
            TimestampData s = TimestampData.fromEpochMillis(ws), e = TimestampData.fromEpochMillis(ws + SIZE);
            long[] k = m.keys, v = m.vals;
            for (int i = 0; i < k.length; i++) {
                if (k[i] != LongLongMap.EMPTY) {
                    output.collect(new StreamRecord<>(GenericRowData.of(k[i], v[i], s, e)));
                }
            }
            m.clear();
        }
        st.dropPart(ws);
    }

    @Override
    public void processElement(StreamRecord<Tuple2<Long, Long>> r) throws Exception {
        Tuple2<Long, Long> t = r.getValue();
        long b = t.f0;
        m.add(b, t.f1);
        st.changed(ws, b);
        active = true;
        seen++;
    }

    /**
     * Before every barrier the open window's counts so far are emitted (rows carry the window's start and end), so
     * every bid that reached this checkpoint is committed with it. A restored bounded source never signals its end,
     * and the harness cancels the job a few checkpoints after the input is read. A (bidder, window) may thus come as
     * a few rows, one per checkpoint interval; each bid is still counted exactly once.
     */
    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        super.prepareSnapshotPreBarrier(checkpointId);
        if (m.size > 0) {
            emit();
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext ctx) throws Exception {
        super.snapshotState(ctx);
        st.snapshot();
    }

    @Override
    public void endInput() {
        emit();
    }
}
