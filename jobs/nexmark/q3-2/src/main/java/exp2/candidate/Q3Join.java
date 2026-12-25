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
import java.util.Arrays;
import java.util.HashMap;

/**
 * The q3 join (auction.seller = person.id), keyed by person id, under {@code unique_person}.
 *
 * <p>Heap state (one set per subtask; ids are global, so no per-key-group split is needed):
 * <ul>
 *   <li>persons: {@code code[id]} (0 unseen, 1 seen in another state, 2..4 OR/ID/CA) and {@code off[id]}, the
 *       offset of the person's name and city in a byte arena; ids outside the dense range go to {@code far}.
 *       OwnedState part 0, one entry per person id. {@code code != 0} is the unique_person guard's seen set.
 *   <li>waiting auctions: seller -> auction ids, for category-10 auctions whose seller has not arrived; removed
 *       when the person arrives. OwnedState part 1, id = seller.
 * </ul>
 */
public final class Q3Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<J, RowData> {
    private static final long PART_PERSON = 0, PART_WAIT = 1;
    private static final int DENSE_MAX = 1 << 30;
    private static final StringData OR = StringData.fromString("OR"), ID = StringData.fromString("ID"),
        CA = StringData.fromString("CA");

    private transient byte[] code;
    private transient int[] off;
    private transient byte[] arena;
    private transient int arenaLen;
    /** Persons outside the dense range: code byte followed by the arena-format strings. */
    private transient HashMap<Long, byte[]> far;
    private transient HashMap<Long, long[]> waiting;
    private transient OwnedState st;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        code = new byte[1 << 16];
        off = new int[1 << 16];
        arena = new byte[1 << 16];
        arenaLen = 0;
        far = new HashMap<>();
        waiting = new HashMap<>();
        st = OwnedState.create(this, "q3", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                if (part == PART_PERSON) {
                    byte c = codeOf(id);
                    if (c == 0) {
                        return false;
                    }
                    out.writeByte(c);
                    if (c >= 2) {
                        byte[] buf;
                        int p;
                        if (dense(id)) {
                            buf = arena;
                            p = off[(int) id];
                        } else {
                            buf = far.get(id);
                            p = 1;
                        }
                        int n = strLen(buf, p);
                        out.write(buf, p, n);
                    }
                    return true;
                }
                long[] w = waiting.get(id);
                if (w == null) {
                    return false;
                }
                int n = (int) w[0];
                out.writeInt(n);
                for (int i = 1; i <= n; i++) {
                    out.writeLong(w[i]);
                }
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == PART_PERSON) {
                    byte c = in.readByte();
                    byte[] s = null;
                    if (c >= 2) {
                        byte[] hdr = new byte[4];
                        in.readFully(hdr, 0, 2);
                        int nl = ((hdr[0] & 0xff) << 8) | (hdr[1] & 0xff);
                        byte[] tmp = new byte[2 + nl + 2];
                        tmp[0] = hdr[0];
                        tmp[1] = hdr[1];
                        in.readFully(tmp, 2, nl + 2);
                        int cl = ((tmp[2 + nl] & 0xff) << 8) | (tmp[3 + nl] & 0xff);
                        s = Arrays.copyOf(tmp, 2 + nl + 2 + cl);
                        in.readFully(s, 4 + nl, cl);
                    }
                    putPerson(id, c, s);
                } else {
                    int n = in.readInt();
                    long[] w = new long[Math.max(4, n + 1)];
                    w[0] = n;
                    for (int i = 1; i <= n; i++) {
                        w[i] = in.readLong();
                    }
                    waiting.put(id, w);
                }
            }
        });
    }

    /** True if the person id is held in the dense arrays (else in {@code far}, or absent). */
    private boolean dense(long id) {
        return id >= 0 && id < code.length && code[(int) id] != 0;
    }

    private byte codeOf(long id) {
        if (dense(id)) {
            return code[(int) id];
        }
        if (far.isEmpty()) {
            return 0;
        }
        byte[] f = far.get(id);
        return f == null ? 0 : f[0];
    }

    /** Length of "len16 name len16 city" at p. */
    private static int strLen(byte[] b, int p) {
        int nl = ((b[p] & 0xff) << 8) | (b[p + 1] & 0xff);
        int q = p + 2 + nl;
        int cl = ((b[q] & 0xff) << 8) | (b[q + 1] & 0xff);
        return 4 + nl + cl;
    }

    /** Stores a person; s is "len16 name len16 city" (null for non-qualifying persons). */
    private void putPerson(long id, byte c, byte[] s) {
        // the dense range grows only near its end, so a far-off id (broken density) cannot blow up the arrays
        if (id >= 0 && id < Math.min(DENSE_MAX, 2L * code.length + (1 << 20))) {
            int i = (int) id;
            if (i >= code.length) {
                int n = (int) Math.min(DENSE_MAX, Math.max((long) i + 1, 2L * code.length));
                code = Arrays.copyOf(code, n);
                off = Arrays.copyOf(off, n);
            }
            code[i] = c;
            if (s != null) {
                if (arenaLen + s.length > arena.length) {
                    arena = Arrays.copyOf(arena, Math.max(arenaLen + s.length, arena.length * 2));
                }
                System.arraycopy(s, 0, arena, arenaLen, s.length);
                off[i] = arenaLen;
                arenaLen += s.length;
            }
        } else {
            byte[] f = new byte[1 + (s == null ? 0 : s.length)];
            f[0] = c;
            if (s != null) {
                System.arraycopy(s, 0, f, 1, s.length);
            }
            far.put(id, f);
        }
    }

    private static byte[] encode(byte[] name, byte[] city) {
        int nl = name == null ? 0 : name.length;
        int cl = city == null ? 0 : city.length;
        if (nl > 0xffff || cl > 0xffff) {
            throw new IllegalStateException("name or city longer than 65535 bytes");
        }
        byte[] s = new byte[4 + nl + cl];
        s[0] = (byte) (nl >>> 8);
        s[1] = (byte) nl;
        if (nl > 0) {
            System.arraycopy(name, 0, s, 2, nl);
        }
        s[2 + nl] = (byte) (cl >>> 8);
        s[3 + nl] = (byte) cl;
        if (cl > 0) {
            System.arraycopy(city, 0, s, 4 + nl, cl);
        }
        return s;
    }

    private void emit(long seller, long auction) {
        byte[] buf;
        int p;
        byte c;
        if (dense(seller)) {
            buf = arena;
            p = off[(int) seller];
            c = code[(int) seller];
        } else {
            buf = far.get(seller);
            p = 1;
            c = buf[0];
        }
        int nl = ((buf[p] & 0xff) << 8) | (buf[p + 1] & 0xff);
        int q = p + 2 + nl;
        int cl = ((buf[q] & 0xff) << 8) | (buf[q + 1] & 0xff);
        GenericRowData row = new GenericRowData(4);
        row.setField(0, StringData.fromBytes(Arrays.copyOfRange(buf, p + 2, p + 2 + nl)));
        row.setField(1, StringData.fromBytes(Arrays.copyOfRange(buf, q + 2, q + 2 + cl)));
        row.setField(2, c == 2 ? OR : c == 3 ? ID : CA);
        row.setField(3, auction);
        output.collect(new StreamRecord<>(row));
    }

    @Override
    public void processElement(StreamRecord<J> record) {
        J j = record.getValue();
        long key = j.key;
        if (j.kind == 0) {
            byte c = codeOf(key);
            if (c >= 2) {
                emit(key, j.id);
            } else if (c == 0) {
                long[] w = waiting.get(key);
                if (w == null) {
                    w = new long[4];
                    waiting.put(key, w);
                } else if (w[0] + 1 >= w.length) {
                    w = Arrays.copyOf(w, w.length * 2);
                    waiting.put(key, w);
                }
                w[(int) ++w[0]] = j.id;
                st.changed(PART_WAIT, key);
            }
            // c == 1: the seller is a person outside OR/ID/CA, who can never be replaced (unique_person)
            return;
        }
        if (codeOf(key) != 0) {
            throw new IllegalStateException("guard: unique_person: person id " + key + " seen twice");
        }
        putPerson(key, j.kind, j.kind >= 2 ? encode(j.name, j.city) : null);
        st.changed(PART_PERSON, key);
        long[] w = waiting.remove(key);
        if (w != null) {
            if (j.kind >= 2) {
                for (int i = 1; i <= (int) w[0]; i++) {
                    emit(key, w[i]);
                }
            }
            st.changed(PART_WAIT, key);
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }
}
