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

/**
 * The window join of q8, keyed by person id / seller. Stage-3 summary per (window_start, id): an optional name and
 * a has_auction bit. The output is append-only and a row (id, name, window_start) is final once its window holds both
 * an on-time person and an on-time auction (unique_person: no second name), so it is emitted at that record; the
 * watermark passing window_end retires the window (later records of it are late and dropped). Stage-4 layout: per open window an open-addressing table id -> (flags, name), an OwnedState
 * entry (part = window_start, id); the unique_person guard keeps every person id ever seen (a dense bitmap per
 * 64 K-id page for lookup, and per (key group, page) the 16-bit offsets, OwnedState entry (part = -1, id = page)).
 */
public final class Q8Operator extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Ev, RowData> {
    static final long WINDOW = 10_000L;
    static final byte HAS_PERSON = 1, HAS_AUCTION = 2;
    static final long SEEN_PART = -1L;

    /** One open window: open-addressing table id -> flags, name. */
    static final class Win {
        final long ws;
        long[] ids = new long[1024];
        byte[] flags = new byte[1024];
        String[] names = new String[1024];
        int size;

        Win(long ws) {
            this.ws = ws;
        }

        int slot(long id) {
            int m = ids.length - 1;
            int i = (int) mix(id) & m;
            while (flags[i] != 0 && ids[i] != id) {
                i = (i + 1) & m;
            }
            return i;
        }

        /** Slot of id, inserting an empty entry (flags still 0: caller sets them). */
        int slotForInsert(long id) {
            if ((size + 1) * 2 > ids.length) {
                grow();
            }
            return slot(id);
        }

        void grow() {
            long[] oi = ids;
            byte[] of = flags;
            String[] on = names;
            ids = new long[oi.length * 2];
            flags = new byte[oi.length * 2];
            names = new String[oi.length * 2];
            for (int j = 0; j < oi.length; j++) {
                if (of[j] != 0) {
                    int i = slot(oi[j]);
                    ids[i] = oi[j];
                    flags[i] = of[j];
                    names[i] = on[j];
                }
            }
        }
    }

    static long mix(long x) {
        x *= 0x9E3779B97F4A7C15L;
        return x ^ (x >>> 29);
    }

    private transient ArrayList<Win> wins;
    private transient Win last;
    /** unique_person guard: page (id >>> 16) -> bitmap of the ids seen (this subtask's key groups). */
    private transient HashMap<Long, long[]> seen;
    /** Per (local key group, page): [count, offsets...] of the seen ids, for the snapshot. */
    private transient HashMap<Long, int[]> seenOffsets;
    private transient int start;
    private transient OwnedState st;
    private transient long wm;
    private transient GenericRowData outRow;
    private transient StreamRecord<RowData> outRec;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        KeyGroupRange range = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
            getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        start = range.getStartKeyGroup();
        wins = new ArrayList<>();
        seen = new HashMap<>();
        seenOffsets = new HashMap<>();
        wm = Long.MIN_VALUE;
        st = OwnedState.create(this, "q8", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                if (part == SEEN_PART) {
                    int[] offs = seenOffsets.get(seenKey(kg, id));
                    if (offs == null) {
                        return false;
                    }
                    int c = offs[0];
                    out.writeInt(c);
                    for (int i = 1; i <= c; i++) {
                        out.writeShort(offs[i]);
                    }
                    return true;
                }
                Win w = find(part);
                if (w == null) {
                    return false;
                }
                int s = w.slot(id);
                if (w.flags[s] == 0) {
                    return false;
                }
                out.writeByte(w.flags[s]);
                String nm = w.names[s];
                out.writeBoolean(nm != null);
                if (nm != null) {
                    out.writeUTF(nm);
                }
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == SEEN_PART) {
                    int c = in.readInt();
                    for (int i = 0; i < c; i++) {
                        long pid = (id << 16) | (in.readShort() & 0xFFFFL);
                        addSeen(kg, pid);
                    }
                    return;
                }
                byte f = in.readByte();
                String nm = in.readBoolean() ? in.readUTF() : null;
                Win w = findOrCreate(part);
                int s = w.slotForInsert(id);
                if (w.flags[s] == 0) {
                    w.size++;
                }
                w.ids[s] = id;
                w.flags[s] = f;
                w.names[s] = nm;
            }
        });
        outRow = new GenericRowData(3);
        outRec = new StreamRecord<>(outRow);
    }

    private long seenKey(int kg, long page) {
        return (page << 8) | (kg - start);
    }

    private boolean isSeen(long id) {
        long[] bm = seen.get(id >>> 16);
        if (bm == null) {
            return false;
        }
        int o = (int) (id & 0xFFFF);
        return (bm[o >>> 6] & (1L << o)) != 0;
    }

    private void addSeen(int kg, long id) {
        long page = id >>> 16;
        long[] bm = seen.get(page);
        if (bm == null) {
            bm = new long[1024];
            seen.put(page, bm);
        }
        int o = (int) (id & 0xFFFF);
        bm[o >>> 6] |= 1L << o;
        long k = seenKey(kg, page);
        int[] offs = seenOffsets.get(k);
        if (offs == null) {
            offs = new int[8];
            seenOffsets.put(k, offs);
        }
        int n = offs[0];
        if (n + 1 >= offs.length) {
            offs = java.util.Arrays.copyOf(offs, offs.length * 2);
            seenOffsets.put(k, offs);
        }
        offs[0] = n + 1;
        offs[n + 1] = o;
    }

    private Win find(long ws) {
        Win l = last;
        if (l != null && l.ws == ws) {
            return l;
        }
        for (int i = 0; i < wins.size(); i++) {
            Win w = wins.get(i);
            if (w.ws == ws) {
                last = w;
                return w;
            }
        }
        return null;
    }

    private Win findOrCreate(long ws) {
        Win w = find(ws);
        if (w == null) {
            w = new Win(ws);
            wins.add(w);
            last = w;
        }
        return w;
    }

    @Override
    public void processElement(StreamRecord<Ev> record) throws Exception {
        Ev e = record.getValue();
        long id = e.id;
        long ws = e.ts - Math.floorMod(e.ts, WINDOW);
        // Flink's window drop: the record's window has already fired (its max timestamp is at or behind the watermark).
        boolean late = ws + WINDOW - 1 <= wm;
        if (e.person) {
            if (isSeen(id)) {
                throw new IllegalStateException("guard: unique_person: person id " + id + " seen twice");
            }
            int kg = st.currentKeyGroup();
            addSeen(kg, id);
            st.changed(SEEN_PART, id >>> 16);
            if (late) {
                return;
            }
            Win w = findOrCreate(ws);
            int s = w.slotForInsert(id);
            if (w.flags[s] == 0) {
                w.size++;
                w.ids[s] = id;
                w.flags[s] = HAS_PERSON;
                w.names[s] = e.name;
            } else {
                // an on-time auction is already in this window: the row is final now (append-only output)
                w.flags[s] = HAS_PERSON | HAS_AUCTION;
                emit(id, e.name, ws);
            }
            st.changed(ws, id);
        } else {
            if (late) {
                return;
            }
            Win w = find(ws);
            if (w != null) {
                int s = w.slot(id);
                if (w.flags[s] != 0) {
                    if ((w.flags[s] & HAS_AUCTION) == 0) {
                        w.flags[s] |= HAS_AUCTION;
                        emit(id, w.names[s], ws);
                        w.names[s] = null;
                        st.changed(ws, id);
                    }
                    return;
                }
            }
            // unique_person: a seller whose person was seen outside this window can never join here.
            if (isSeen(id)) {
                return;
            }
            if (w == null) {
                w = findOrCreate(ws);
            }
            int s = w.slotForInsert(id);
            w.size++;
            w.ids[s] = id;
            w.flags[s] = HAS_AUCTION;
            st.changed(ws, id);
        }
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long t = mark.getTimestamp();
        if (t > wm) {
            wm = t;
            for (int i = wins.size() - 1; i >= 0; i--) {
                Win w = wins.get(i);
                if (w.ws + WINDOW - 1 <= t) {
                    // the window closes: its rows were emitted when they became complete; retire its entries
                    wins.remove(i);
                    st.dropPart(w.ws);
                    last = null;
                }
            }
        }
        super.processWatermark(mark);
    }

    private void emit(long id, String name, long ws) {
        outRow.setField(0, id);
        outRow.setField(1, name == null ? null : StringData.fromString(name));
        outRow.setField(2, TimestampData.fromEpochMillis(ws));
        output.collect(outRec);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }
}
