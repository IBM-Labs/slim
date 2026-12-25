// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

import java.io.IOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * The window join of q8, keyed by person id (= seller). State (Stage 4):
 * <ul>
 *   <li>'win': per open window (ws), an open-addressing table person id -> (flags, name); flags bit 1 = person seen
 *       (name set), bit 2 = some auction of that seller. OwnedState entry (ws / 10 s, id). A window fires when the
 *       watermark reaches ws + 10 s - 1 (Flink's window maxTimestamp): it emits (id, name, ws) for slots with both
 *       bits, is freed and its part dropped. Records of an already fired window are dropped, as Flink's windows do.
 *   <li>'seen': the person_unique guard, per key group a page (id >> 16) -> sorted char[] of the low 16 bits.
 *       OwnedState entry (-1, id >> 16). Part -2 holds the per-key-group fired watermark (restored conservatively).
 * </ul>
 */
public final class Q8Join extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<Q8Job.Ev, RowData>, BoundedOneInput {

    private static final long GUARD_PART = -1L;
    private static final long WM_PART = -2L;

    /** One open window: open addressing over ids, parallel arrays. flags == 0 marks a free slot. */
    static final class Win {
        final long ws;
        long[] keys = new long[1024];
        String[] names = new String[1024];
        byte[] flags = new byte[1024];
        int size;

        Win(long ws) {
            this.ws = ws;
        }

        int slot(long id) {
            int m = keys.length - 1;
            int i = (int) ((id * 0x9E3779B97F4A7C15L) >>> 40) & m;
            while (flags[i] != 0 && keys[i] != id) {
                i = (i + 1) & m;
            }
            return i;
        }

        /** Slot of id, inserting a free slot (flags still 0: caller sets them). */
        int insert(long id) {
            if ((size + 1) * 2 > keys.length) {
                grow();
            }
            int i = slot(id);
            if (flags[i] == 0) {
                keys[i] = id;
                size++;
            }
            return i;
        }

        void grow() {
            long[] ok = keys;
            String[] on = names;
            byte[] of = flags;
            keys = new long[ok.length * 2];
            names = new String[ok.length * 2];
            flags = new byte[ok.length * 2];
            for (int j = 0; j < ok.length; j++) {
                if (of[j] != 0) {
                    int i = slot(ok[j]);
                    keys[i] = ok[j];
                    names[i] = on[j];
                    flags[i] = of[j];
                }
            }
        }
    }

    /** Guard page: sorted low 16 bits of the person ids seen in one (key group, id >> 16). */
    static final class Page {
        char[] a = new char[16];
        int n;

        /** Adds x; returns false if it was already present. */
        boolean add(char x) {
            int lo = 0, hi = n - 1;
            while (lo <= hi) {
                int mid = (lo + hi) >>> 1;
                char v = a[mid];
                if (v < x) {
                    lo = mid + 1;
                } else if (v > x) {
                    hi = mid - 1;
                } else {
                    return false;
                }
            }
            if (n == a.length) {
                a = java.util.Arrays.copyOf(a, n * 2);
            }
            System.arraycopy(a, lo, a, lo + 1, n - lo);
            a[lo] = x;
            n++;
            return true;
        }
    }

    private transient TreeMap<Long, Win> wins;
    private transient Win last;
    private transient HashMap<Long, Page>[] seen;
    private transient int start;
    private transient int nkg;
    private transient OwnedState st;
    /** Largest watermark this operator has fired windows for (records of windows ending at or before it are late). */
    private transient long wm;
    private transient long restoredWm;

    @Override
    @SuppressWarnings("unchecked")
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        wins = new TreeMap<>();
        wm = Long.MIN_VALUE;
        restoredWm = Long.MAX_VALUE;
        KeyGroupRange range = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
            getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        start = range.getStartKeyGroup();
        nkg = range.getNumberOfKeyGroups();
        seen = new HashMap[nkg];
        for (int i = 0; i < nkg; i++) {
            seen[i] = new HashMap<>();
        }
        st = OwnedState.create(this, "q8", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                if (part == WM_PART) {
                    out.writeLong(wm);
                    return true;
                }
                if (part == GUARD_PART) {
                    Page p = seenOf(kg).get(id);
                    if (p == null) {
                        return false;
                    }
                    out.writeInt(p.n);
                    for (int i = 0; i < p.n; i++) {
                        out.writeChar(p.a[i]);
                    }
                    return true;
                }
                Win w = wins.get(part * Q8Job.WINDOW);
                if (w == null) {
                    return false;
                }
                int i = w.slot(id);
                if (w.flags[i] == 0) {
                    return false;
                }
                out.writeByte(w.flags[i]);
                if ((w.flags[i] & 1) != 0) {
                    out.writeUTF(w.names[i]);
                }
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == WM_PART) {
                    restoredWm = Math.min(restoredWm, in.readLong());
                    return;
                }
                if (part == GUARD_PART) {
                    int n = in.readInt();
                    Page p = new Page();
                    p.a = new char[Math.max(16, n)];
                    for (int i = 0; i < n; i++) {
                        p.a[i] = in.readChar();
                    }
                    p.n = n;
                    seenOf(kg).put(id, p);
                    return;
                }
                long ws = part * Q8Job.WINDOW;
                Win w = wins.computeIfAbsent(ws, Win::new);
                int i = w.insert(id);
                byte f = in.readByte();
                w.flags[i] = f;
                if ((f & 1) != 0) {
                    w.names[i] = in.readUTF();
                }
            }
        });
        if (restoredWm != Long.MAX_VALUE) {
            wm = restoredWm;
        }
    }

    private HashMap<Long, Page> seenOf(int kg) {
        return seen[kg - start];
    }

    @Override
    public void processElement(StreamRecord<Q8Job.Ev> record) {
        Q8Job.Ev e = record.getValue();
        long id = e.id;
        if (e.name != null) {
            int kg = st.currentKeyGroup();
            long page = id >> 16;
            HashMap<Long, Page> m = seenOf(kg);
            Page p = m.get(page);
            if (p == null) {
                p = new Page();
                m.put(page, p);
            }
            if (!p.add((char) (id & 0xFFFF))) {
                throw new IllegalStateException("guard: person_unique: person id " + id + " seen twice");
            }
            st.changed(GUARD_PART, page);
        }
        long ws = e.ws;
        if (ws + Q8Job.WINDOW - 1 <= wm) {
            return; // late: its window has fired (Flink window semantics)
        }
        Win w = last;
        if (w == null || w.ws != ws) {
            w = wins.get(ws);
            if (w == null) {
                w = new Win(ws);
                wins.put(ws, w);
            }
            last = w;
        }
        int i = w.insert(id);
        byte f = w.flags[i];
        byte nf;
        if (e.name != null) {
            nf = (byte) (f | 1);
            w.names[i] = e.name;
        } else {
            nf = (byte) (f | 2);
            if (nf == f) {
                return;
            }
        }
        w.flags[i] = nf;
        st.changed(ws / Q8Job.WINDOW, id);
    }

    private void fire(long upTo) {
        boolean any = false;
        Iterator<Map.Entry<Long, Win>> it = wins.entrySet().iterator();
        while (it.hasNext()) {
            Win w = it.next().getValue();
            if (w.ws + Q8Job.WINDOW - 1 > upTo) {
                break;
            }
            TimestampData stime = TimestampData.fromEpochMillis(w.ws);
            for (int i = 0; i < w.flags.length; i++) {
                if (w.flags[i] == 3) {
                    output.collect(new StreamRecord<>(
                        GenericRowData.of(w.keys[i], StringData.fromString(w.names[i]), stime)));
                }
            }
            it.remove();
            if (last == w) {
                last = null;
            }
            st.dropPart(w.ws / Q8Job.WINDOW);
            any = true;
        }
        if (upTo > wm) {
            wm = upTo;
            if (any) {
                for (int kg = start; kg < start + nkg; kg++) {
                    st.changedIn(kg, WM_PART, 0L);
                }
            }
        }
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        fire(mark.getTimestamp());
        super.processWatermark(mark);
    }

    @Override
    public void endInput() {
        fire(Long.MAX_VALUE);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }
}
