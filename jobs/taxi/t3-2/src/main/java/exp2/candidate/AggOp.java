// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;

/**
 * COUNT(DISTINCT do_zone) per (pu_zone, day): the summary (key, bitmask, other) of Stage 3, heap state through
 * OwnedState "agg". Part 0: id = pu << 22 | (day + 2^21) for in-range groups; part 1: id = st.code of the group for
 * the rest (null pu_zone or day). Upsert rows of the groups that changed are emitted before every barrier and at the
 * end of input.
 */
final class AggOp extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Jo, RowData>, BoundedOneInput {
    static final int WORDS = 5; // do_zone 0..319

    static final class Grp {
        long part, id;
        boolean puNull, dayNull;
        long pu, day;
        final long[] bits = new long[WORDS];
        HashSet<Long> other;
        int kg;
        boolean dirty;

        long count() {
            long c = 0;
            for (long b : bits) c += Long.bitCount(b);
            return c + (other == null ? 0 : other.size());
        }

        /** Adds a zone; true if it was new. */
        boolean add(long z) {
            if (z >= 0 && z < 64 * WORDS) {
                long m = 1L << (z & 63);
                int w = (int) (z >>> 6);
                if ((bits[w] & m) != 0) return false;
                bits[w] |= m;
                return true;
            }
            if (other == null) other = new HashSet<>();
            return other.add(z);
        }
    }

    private transient HashMap<Long, Grp> p0, p1;
    private transient ArrayList<Grp> dirty;
    private transient OwnedState st;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        p0 = new HashMap<>();
        p1 = new HashMap<>();
        dirty = new ArrayList<>();
        st = OwnedState.create(this, "agg", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                Grp g = (part == 0 ? p0 : p1).get(id);
                if (g == null) return false;
                o.writeBoolean(g.puNull);
                o.writeLong(g.pu);
                o.writeBoolean(g.dayNull);
                o.writeLong(g.day);
                for (long b : g.bits) o.writeLong(b);
                int n = g.other == null ? 0 : g.other.size();
                o.writeInt(n);
                if (n > 0) for (long z : g.other) o.writeLong(z);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                Grp g = new Grp();
                g.part = part;
                g.id = id;
                g.kg = kg;
                g.puNull = in.readBoolean();
                g.pu = in.readLong();
                g.dayNull = in.readBoolean();
                g.day = in.readLong();
                for (int i = 0; i < WORDS; i++) g.bits[i] = in.readLong();
                int n = in.readInt();
                for (int i = 0; i < n; i++) {
                    if (g.other == null) g.other = new HashSet<>();
                    g.other.add(in.readLong());
                }
                (part == 0 ? p0 : p1).put(id, g);
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Jo> r) {
        Jo j = r.getValue();
        Grp g;
        long part, id;
        if (!j.puNull && !j.dayNull && j.pu >= 0 && j.pu < (1L << 30)
            && j.day >= -JoinOp.DAY_OFF && j.day < JoinOp.DAY_OFF) {
            part = 0;
            id = (j.pu << 22) | (j.day + JoinOp.DAY_OFF);
            g = p0.get(id);
        } else {
            part = 1;
            id = st.code((j.puNull ? "n" : Long.toString(j.pu)) + "|" + (j.dayNull ? "n" : Long.toString(j.day)));
            g = p1.get(id);
        }
        boolean changed = false;
        if (g == null) {
            g = new Grp();
            g.part = part;
            g.id = id;
            g.puNull = j.puNull;
            g.pu = j.pu;
            g.dayNull = j.dayNull;
            g.day = j.day;
            (part == 0 ? p0 : p1).put(id, g);
            changed = true;
        }
        g.kg = st.currentKeyGroup();
        if (!j.doNull && g.add(j.doZone)) changed = true;
        if (changed) {
            st.changed(part, id);
            if (!g.dirty) {
                g.dirty = true;
                dirty.add(g);
            }
        }
    }

    private void flush() {
        for (Grp g : dirty) {
            g.dirty = false;
            GenericRowData row = new GenericRowData(3);
            row.setField(0, g.puNull ? null : g.pu);
            row.setField(1, g.dayNull ? null : StringData.fromString(LocalDate.ofEpochDay(g.day).toString()));
            row.setField(2, g.count());
            output.collect(new StreamRecord<>(row));
        }
        dirty.clear();
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }

    @Override
    public void endInput() {
        flush();
    }
}
