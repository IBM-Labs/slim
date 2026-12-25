// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import java.io.IOException;
import java.util.HashMap;

/**
 * The q3 join, keyed by seller = person id (Stage 3 summary, Stage 4 layout).
 *
 * <p>Person slots: a paged dense long[] indexed by person id (pages of 4096), a HashMap fallback for ids outside
 * [0, 2^31). Slot 0 = unseen, -1 = person seen but not in OR/ID/CA, otherwise PRESENT | name code | city code | state.
 * Codes are the numbers of OwnedState's per-key-group dictionary. The slots are also the person_unique guard's
 * seen-set. Pending auctions: seller -> auction ids (with multiplicity: auction_unique is not relied on), removed
 * when the seller's person arrives. OwnedState entries: (PERSON, person id) and (PENDING, seller).
 */
final class Q3Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<Q3Job.Rec, RowData> {
    private static final long PERSON = 0, PENDING = 1;
    private static final int PAGE_BITS = 12, PAGE = 1 << PAGE_BITS;
    private static final long PRESENT = 1L << 60, OTHER = -1L;
    private static final int CODE_BITS = 29;
    private static final long CODE_MASK = (1L << CODE_BITS) - 1;

    /** Stands for a null name or city (tuples cannot hold null). */
    static final String NULL = "\u0000null";

    private transient long[][] pages;
    private transient HashMap<Long, Long> fallback;
    private transient HashMap<Long, long[]> pending;
    private transient OwnedState st;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        pages = new long[1024][];
        fallback = new HashMap<>();
        pending = new HashMap<>();
        st = OwnedState.create(this, "q3", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                if (part == PERSON) {
                    long v = slot(id);
                    if (v == 0) {
                        return false;
                    }
                    out.writeLong(v);
                    return true;
                }
                long[] l = pending.get(id);
                if (l == null) {
                    return false;
                }
                int n = (int) l[0];
                out.writeInt(n);
                for (int i = 1; i <= n; i++) {
                    out.writeLong(l[i]);
                }
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == PERSON) {
                    setSlot(id, in.readLong());
                } else {
                    int n = in.readInt();
                    long[] l = new long[Math.max(n + 1, 2)];
                    l[0] = n;
                    for (int i = 1; i <= n; i++) {
                        l[i] = in.readLong();
                    }
                    pending.put(id, l);
                }
            }
        });
    }

    private long slot(long id) {
        if (id >= 0 && id < Integer.MAX_VALUE) {
            int p = (int) (id >>> PAGE_BITS);
            if (p < pages.length && pages[p] != null) {
                return pages[p][(int) id & (PAGE - 1)];
            }
            return 0;
        }
        Long v = fallback.get(id);
        return v == null ? 0 : v;
    }

    private void setSlot(long id, long v) {
        if (id >= 0 && id < Integer.MAX_VALUE) {
            int p = (int) (id >>> PAGE_BITS);
            if (p >= pages.length) {
                long[][] np = new long[Math.max(pages.length * 2, p + 1)][];
                System.arraycopy(pages, 0, np, 0, pages.length);
                pages = np;
            }
            if (pages[p] == null) {
                pages[p] = new long[PAGE];
            }
            pages[p][(int) id & (PAGE - 1)] = v;
        } else {
            fallback.put(id, v);
        }
    }

    private long number(String s) {
        long n = st.code(s) & ((1L << 40) - 1);
        if (n > CODE_MASK) {
            throw new IllegalStateException("q3: dictionary code overflow");
        }
        return n;
    }

    private StringData str(int kg, long n) {
        String s = st.string(((long) kg << 40) | n);
        return NULL.equals(s) ? null : StringData.fromString(s);
    }

    private void emit(long v, long aid) {
        int kg = st.currentKeyGroup();
        GenericRowData r = new GenericRowData(4);
        r.setField(0, str(kg, (v >>> (2 + CODE_BITS)) & CODE_MASK));
        r.setField(1, str(kg, (v >>> 2) & CODE_MASK));
        r.setField(2, StringData.fromString((v & 3) == 1 ? "OR" : (v & 3) == 2 ? "ID" : "CA"));
        r.setField(3, aid);
        output.collect(new StreamRecord<>(r));
    }

    @Override
    public void processElement(StreamRecord<Q3Job.Rec> record) {
        Q3Job.Rec r = record.getValue();
        long key = r.f0;
        long aid = r.f1;
        long v = slot(key);
        if (aid != -1) {
            // category-10 auction of seller key
            if (v == OTHER) {
                return;
            }
            if (v != 0) {
                emit(v, aid);
                return;
            }
            long[] l = pending.get(key);
            if (l == null) {
                l = new long[2];
                pending.put(key, l);
            } else if (l[0] + 1 >= l.length) {
                long[] nl = new long[l.length * 2];
                System.arraycopy(l, 0, nl, 0, l.length);
                l = nl;
                pending.put(key, l);
            }
            l[(int) ++l[0]] = aid;
            st.changed(PENDING, key);
            return;
        }
        // person
        if (v != 0) {
            throw new IllegalStateException("guard: person_unique: person id " + key + " seen twice");
        }
        String state = r.f4;
        int si = state.equals("OR") ? 1 : state.equals("ID") ? 2 : state.equals("CA") ? 3 : 0;
        if (si == 0) {
            v = OTHER;
        } else {
            v = PRESENT | (number(r.f2) << (2 + CODE_BITS)) | (number(r.f3) << 2) | si;
        }
        setSlot(key, v);
        st.changed(PERSON, key);
        long[] l = pending.remove(key);
        if (l != null) {
            st.changed(PENDING, key);
            if (v != OTHER) {
                for (int i = 1; i <= l[0]; i++) {
                    emit(v, l[i]);
                }
            }
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }
}
