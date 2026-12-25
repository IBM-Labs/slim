// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.io.IOException;
import java.util.HashMap;

/**
 * The trip join (summary (p, d) of Stage 3), keyed by trip >> 6 so that a 64-bit page of the finished-trip bitmap
 * lives in one key group. Heap state, checkpointed through OwnedState "join":
 * part 1, id trip: the pending side (packed long, or an exotic record with nulls / out-of-range values);
 * part 2, id trip >> 6: the page of finished trips (guards of unique_pickup / unique_dropoff).
 * A pair record (both sides matched before the shuffle by {@link PreJoin}) is split into its sides, in their order
 * of arrival, whenever the trip already has state here, so that each guard sees (and may set aside) one record.
 * Emits (pu_zone, day, do_zone) once per matched trip, unless this subtask already sent that tuple since its start
 * (a cache, not state: the aggregate is a set union, so a re-send after a restore is harmless).
 */
final class JoinOp extends AbstractStreamOperator<Jo> implements OneInputStreamOperator<Ev, Jo> {
    static final long P_TAG = 1L << 62, D_TAG = 2L << 62, TAG_MASK = 3L << 62;
    static final long DAY_OFF = 1L << 21;
    static final int PART_PEND = 1, PART_DONE = 2;

    private transient LongLongMap pend;
    private transient HashMap<Long, Ev> exo;
    /** Finished-trip pages 0..DENSE_MAX-1 by index (trip ids are dense globally); the rest in {@link #done}. */
    static final long DENSE_MAX = 1L << 24;
    private transient long[] dense;
    private transient LongLongMap done;
    private transient LongLongMap sent;
    private transient OwnedState st;
    private transient Jo out;
    private transient StreamRecord<Jo> outRec;
    private transient Ev sideP, sideD;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        pend = new LongLongMap(1 << 16);
        exo = new HashMap<>();
        done = new LongLongMap(1 << 16);
        dense = new long[1 << 16];
        sent = new LongLongMap(1 << 16);
        out = new Jo();
        outRec = new StreamRecord<>(out);
        sideP = new Ev();
        sideD = new Ev();
        st = OwnedState.create(this, "join", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                if (part == PART_DONE) {
                    long bits;
                    if (id >= 0 && id < DENSE_MAX) {
                        bits = id < dense.length ? dense[(int) id] : 0;
                    } else {
                        bits = done.get(id, 0);
                    }
                    if (bits == 0) return false;
                    o.writeLong(bits);
                    return true;
                }
                int i = pend.find(id);
                if (i >= 0) {
                    o.writeByte(0);
                    o.writeLong(pend.vals[i]);
                    return true;
                }
                Ev e = exo.get(id);
                if (e == null) return false;
                o.writeByte(1);
                o.writeLong(e.zone);
                o.writeLong(e.meta);
                o.writeLong(e.zone2);
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == PART_DONE) {
                    long bits = in.readLong();
                    if (id >= 0 && id < DENSE_MAX) {
                        ensure(id);
                        dense[(int) id] = bits;
                    } else {
                        done.put(id, bits);
                    }
                    return;
                }
                if (in.readByte() == 0) {
                    pend.put(id, in.readLong());
                    return;
                }
                Ev e = new Ev();
                e.trip = id;
                e.zone = in.readLong();
                e.meta = in.readLong();
                e.zone2 = in.readLong();
                exo.put(id, e);
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Ev> r) {
        // bounded_disorder: no state of this operator is retired by the watermark (t3 has no time predicate), so a
        // record behind the watermark is processed exactly like any other and cannot meet an evicted key.
        Ev e = r.getValue();
        if (!e.pair()) {
            single(e);
            return;
        }
        long t = e.trip;
        long page = t >> 6;
        long bit = 1L << (t & 63);
        boolean isDense = page >= 0 && page < DENSE_MAX;
        long have = isDense ? (page < dense.length ? dense[(int) page] : 0) : done.get(page, 0);
        if ((have & bit) == 0 && pend.find(t) < 0 && (exo.isEmpty() || !exo.containsKey(t))) {
            emitCommon(e.zoneNull(), e.zone, e.dayNull(), e.day(), e.zone2Null(), e.zone2);
            if (isDense) {
                ensure(page);
                dense[(int) page] |= bit;
            } else {
                done.put(page, done.get(page, 0) | bit);
            }
            st.changed(PART_DONE, page);
            return;
        }
        // a guard may fire: process the two sides one by one, in their order of arrival
        Ev p = sideP, d = sideD;
        p.trip = t;
        p.zone = e.zone;
        p.zone2 = 0;
        p.meta = (e.meta & ~63L) | (e.meta & 6);
        d.trip = t;
        d.zone = e.zone2;
        d.zone2 = 0;
        d.meta = 1 | 4 | (e.zone2Null() ? 2 : 0);
        if (e.dropoffFirst()) {
            single(d);
            single(p);
        } else {
            single(p);
            single(d);
        }
    }

    private void single(Ev e) {
        long t = e.trip;
        long page = t >> 6;
        long bit = 1L << (t & 63);
        boolean pickup = e.pickup();
        boolean isDense = page >= 0 && page < DENSE_MAX;
        long have = isDense ? (page < dense.length ? dense[(int) page] : 0) : done.get(page, 0);
        if ((have & bit) != 0) {
            throw new IllegalStateException(pickup
                ? "guard: unique_pickup: second pickup of finished trip " + t
                : "guard: unique_dropoff: second dropoff of finished trip " + t);
        }
        int i = pend.find(t);
        if (i >= 0) {
            long v = pend.vals[i];
            long tag = v & TAG_MASK;
            if ((tag == P_TAG) == pickup) {
                throw new IllegalStateException(pickup
                    ? "guard: unique_pickup: second pickup of pending trip " + t
                    : "guard: unique_dropoff: second dropoff of pending trip " + t);
            }
            pend.remove(t);
            if (pickup) {
                emitCommon(e.zoneNull(), e.zone, e.dayNull(), e.day(), false, v & ~TAG_MASK);
            } else {
                long p = v & ~TAG_MASK;
                emitCommon(false, p >>> 22, false, (p & ((1L << 22) - 1)) - DAY_OFF, e.zoneNull(), e.zone);
            }
            finish(t, page, bit, isDense);
            return;
        }
        if (!exo.isEmpty()) {
            Ev x = exo.get(t);
            if (x != null) {
                if (x.pickup() == pickup) {
                    throw new IllegalStateException(pickup
                        ? "guard: unique_pickup: second pickup of pending trip " + t
                        : "guard: unique_dropoff: second dropoff of pending trip " + t);
                }
                exo.remove(t);
                Ev p = pickup ? e : x, d = pickup ? x : e;
                emitCommon(p.zoneNull(), p.zone, p.dayNull(), p.day(), d.zoneNull(), d.zone);
                finish(t, page, bit, isDense);
                return;
            }
        }
        // first side of the trip: keep it
        if (pickup) {
            if (!e.zoneNull() && !e.dayNull() && e.zone >= 0 && e.zone < (1L << 30)
                && e.day() >= -DAY_OFF && e.day() < DAY_OFF) {
                pend.put(t, P_TAG | (e.zone << 22) | (e.day() + DAY_OFF));
            } else {
                exo.put(t, copy(e));
            }
        } else {
            if (!e.zoneNull() && e.zone >= 0 && e.zone < (1L << 60)) {
                pend.put(t, D_TAG | e.zone);
            } else {
                exo.put(t, copy(e));
            }
        }
        st.changed(PART_PEND, t);
    }

    private static Ev copy(Ev e) {
        Ev c = new Ev();
        c.trip = e.trip;
        c.zone = e.zone;
        c.meta = e.meta;
        c.zone2 = e.zone2;
        return c;
    }

    private void ensure(long page) {
        if (page >= dense.length) {
            int n = dense.length;
            while (n <= page) n <<= 1;
            dense = java.util.Arrays.copyOf(dense, n);
        }
    }

    private void finish(long t, long page, long bit, boolean isDense) {
        st.changed(PART_PEND, t);
        if (isDense) {
            ensure(page);
            dense[(int) page] |= bit;
        } else {
            done.put(page, done.get(page, 0) | bit);
        }
        st.changed(PART_DONE, page);
    }

    /** day is the epoch day; dropoff zone v when present. */
    private void emitCommon(boolean puNull, long pu, boolean dayNull, long day, boolean doNull, long doZone) {
        if (!puNull && !dayNull && !doNull && pu >= 0 && pu < (1L << 16) && doZone >= 0 && doZone < 512
            && day >= -DAY_OFF && day < DAY_OFF) {
            long k = (pu << 31) | ((day + DAY_OFF) << 9) | doZone;
            if (sent.contains(k)) return;
            sent.put(k, 1);
        }
        out.puNull = puNull;
        out.pu = pu;
        out.dayNull = dayNull;
        out.day = day;
        out.doNull = doNull;
        out.doZone = doZone;
        output.collect(outRec);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }
}
