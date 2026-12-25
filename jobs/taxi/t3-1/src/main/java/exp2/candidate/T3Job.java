// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

/**
 * Trace t3 (see t3.sql): per (pu_zone, day) the number of distinct do_zones of its joined trips.
 *
 * <p>Source -> project (chained) to (trip, payload) -> keyBy trip block (trip >> 6) -> join (Stage-3 join summary:
 * the unmatched half per trip, plus a 2-bit-per-trip uniqueness guard bitmap) -> local dedupe of (group, do_zone)
 * -> keyBy group -> agg (Stage-3 agg summary: a do_zone bitmask per group), upsert rows emitted before every
 * checkpoint barrier and at end of input. All heap state goes through OwnedState.
 */
public final class T3Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"pu_zone", "day", "do_zones"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), new BigIntType()});

    /** Null marker for an int field (zone or epoch day). */
    static final int NULL_INT = Integer.MIN_VALUE;
    /** Day field of a dropoff payload: marks the side. */
    static final int DROP_DAY = Integer.MIN_VALUE + 1;
    static final int BLOCK_SHIFT = 6;

    static long pack(int hi, int lo) {
        return ((long) hi << 32) | (lo & 0xFFFFFFFFL);
    }

    static int zoneInt(RowData r, int i) {
        if (r.isNullAt(i)) return NULL_INT;
        long z = r.getLong(i);
        if (z <= NULL_INT + 1 || z > Integer.MAX_VALUE) {
            throw new IllegalStateException("zone id out of the supported int range: " + z);
        }
        return (int) z;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        TypeInformation<Tuple2<Long, Long>> tt = Types.TUPLE(Types.LONG, Types.LONG);
        DataStream<Tuple2<Long, Long>> proj = events.flatMap(new Project()).returns(tt).name("project");
        DataStream<Tuple2<Long, Long>> joined = proj
            .keyBy(new BlockKey())
            .transform("join", tt, new JoinOp());
        DataStream<RowData> rows = joined
            .keyBy(new GroupKey())
            .transform("agg", InternalTypeInfo.of(OUT), new AggOp());

        String[] key = {"pu_zone", "day"}; // the skeleton's KEY, local: a static array is mutable
        Plumbing.sink(rows, OUT, key, a);
        env.execute(a.get("job-name"));
    }

    /** (trip, payload): pickup payload = pack(pu_zone, epochDay); dropoff payload = pack(do_zone, DROP_DAY). */
    static final class Project implements FlatMapFunction<RowData, Tuple2<Long, Long>> {
        private final Tuple2<Long, Long> out = new Tuple2<>();

        @Override
        public void flatMap(RowData e, Collector<Tuple2<Long, Long>> c) {
            if (e.getInt(Plumbing.EVENT_TYPE) == Plumbing.PICKUP) {
                RowData p = e.getRow(Plumbing.PICKUP_ROW, 4);
                if (p.isNullAt(Plumbing.P_TRIP)) return; // an inner join never matches a NULL trip
                int day = p.isNullAt(Plumbing.P_DATE_TIME) ? NULL_INT
                    : (int) Math.floorDiv(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond(), 86_400_000L);
                out.f0 = p.getLong(Plumbing.P_TRIP);
                out.f1 = pack(zoneInt(p, Plumbing.P_PU_ZONE), day);
            } else {
                RowData d = e.getRow(Plumbing.DROPOFF_ROW, 6);
                if (d.isNullAt(Plumbing.D_TRIP)) return;
                out.f0 = d.getLong(Plumbing.D_TRIP);
                out.f1 = pack(zoneInt(d, Plumbing.D_DO_ZONE), DROP_DAY);
            }
            c.collect(out);
        }
    }

    static final class BlockKey implements KeySelector<Tuple2<Long, Long>, Long> {
        @Override
        public Long getKey(Tuple2<Long, Long> t) {
            return t.f0 >> BLOCK_SHIFT;
        }
    }

    static final class GroupKey implements KeySelector<Tuple2<Long, Long>, Long> {
        @Override
        public Long getKey(Tuple2<Long, Long> t) {
            return t.f0;
        }
    }

    /**
     * Join on trip. Per trip block (64 trips, the operator's key): two guard words (pickup seen, dropoff seen),
     * dense over blocks [0, 2^22) with a hash-map fallback. Per unmatched trip: its half in an open-addressing map.
     * Emits (group = pack(pu_zone, epochDay), do_zone as long, Long.MIN_VALUE for NULL) once per (group, do_zone)
     * per subtask: a repeat cannot change a distinct count, and the agg's state at a checkpoint holds every row
     * emitted before the barrier, so the dedupe set needs no state.
     */
    static final class JoinOp extends AbstractStreamOperator<Tuple2<Long, Long>>
        implements OneInputStreamOperator<Tuple2<Long, Long>, Tuple2<Long, Long>> {
        static final int DENSE_BLOCKS = 1 << 22;
        static final long P_BITS = 0, P_PICK = 1, P_DROP = 2;

        private transient long[] pickBits, dropBits;
        private transient HashMap<Long, long[]> farBits;
        private transient LongLongMap pendPick, pendDrop;
        private transient HashMap<Long, long[]> sent;
        private transient OwnedState st;
        private transient Tuple2<Long, Long> out;
        private transient StreamRecord<Tuple2<Long, Long>> outRec;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            pickBits = new long[DENSE_BLOCKS];
            dropBits = new long[DENSE_BLOCKS];
            farBits = new HashMap<>();
            pendPick = new LongLongMap(1 << 16);
            pendDrop = new LongLongMap(1 << 10);
            sent = new HashMap<>();
            out = new Tuple2<>();
            outRec = new StreamRecord<>(out);
            st = OwnedState.create(this, "join", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                    if (part == P_BITS) {
                        long p, d;
                        if (id >= 0 && id < DENSE_BLOCKS) {
                            p = pickBits[(int) id];
                            d = dropBits[(int) id];
                        } else {
                            long[] w = farBits.get(id);
                            if (w == null) return false;
                            p = w[0];
                            d = w[1];
                        }
                        if ((p | d) == 0) return false;
                        o.writeLong(p);
                        o.writeLong(d);
                        return true;
                    }
                    LongLongMap m = part == P_PICK ? pendPick : pendDrop;
                    long v = m.get(id, Long.MIN_VALUE);
                    if (v == Long.MIN_VALUE && !m.contains(id)) return false;
                    o.writeLong(v);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    if (part == P_BITS) {
                        long p = in.readLong(), d = in.readLong();
                        if (id >= 0 && id < DENSE_BLOCKS) {
                            pickBits[(int) id] = p;
                            dropBits[(int) id] = d;
                        } else {
                            farBits.put(id, new long[] {p, d});
                        }
                    } else {
                        (part == P_PICK ? pendPick : pendDrop).put(id, in.readLong());
                    }
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Tuple2<Long, Long>> r) {
            long trip = r.getValue().f0;
            long payload = r.getValue().f1;
            long block = trip >> BLOCK_SHIFT;
            long bit = 1L << (trip & 63);
            boolean dense = block >= 0 && block < DENSE_BLOCKS;
            long[] far = null;
            long p, d;
            if (dense) {
                p = pickBits[(int) block];
                d = dropBits[(int) block];
            } else {
                far = farBits.computeIfAbsent(block, k -> new long[2]);
                p = far[0];
                d = far[1];
            }
            if ((int) payload == DROP_DAY) {
                if ((d & bit) != 0) {
                    throw new IllegalStateException("guard: unique_dropoff: second dropoff of trip " + trip);
                }
                d |= bit;
                if (dense) dropBits[(int) block] = d; else far[1] = d;
                st.changed(P_BITS, block);
                int doZone = (int) (payload >> 32);
                if ((p & bit) != 0) {
                    long pick = pendPick.get(trip, 0);
                    pendPick.remove(trip);
                    st.changed(P_PICK, trip);
                    emit(pick, doZone);
                } else {
                    pendDrop.put(trip, doZone);
                    st.changed(P_DROP, trip);
                }
            } else {
                if ((p & bit) != 0) {
                    throw new IllegalStateException("guard: unique_pickup: second pickup of trip " + trip);
                }
                p |= bit;
                if (dense) pickBits[(int) block] = p; else far[0] = p;
                st.changed(P_BITS, block);
                if ((d & bit) != 0) {
                    int doZone = (int) pendDrop.get(trip, 0);
                    pendDrop.remove(trip);
                    st.changed(P_DROP, trip);
                    emit(payload, doZone);
                } else {
                    pendPick.put(trip, payload);
                    st.changed(P_PICK, trip);
                }
            }
        }

        /** group = pack(pu_zone, epochDay); doZone NULL_INT for NULL. */
        private void emit(long group, int doZone) {
            if (doZone >= 0 && doZone < 319 || doZone == NULL_INT) {
                int b = doZone == NULL_INT ? 319 : doZone;
                long[] m = sent.get(group);
                if (m == null) {
                    m = new long[5];
                    sent.put(group, m);
                }
                long w = 1L << (b & 63);
                if ((m[b >> 6] & w) != 0) return;
                m[b >> 6] |= w;
            }
            out.f0 = group;
            out.f1 = doZone == NULL_INT ? Long.MIN_VALUE : (long) doZone;
            output.collect(outRec);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }
    }

    /** COUNT(DISTINCT do_zone) per group: a mask over zones 0..318 (bit 319 unused here), others in a set. */
    static final class AggOp extends AbstractStreamOperator<RowData>
        implements OneInputStreamOperator<Tuple2<Long, Long>, RowData>, BoundedOneInput {
        static final class Group {
            final long[] mask = new long[5];
            HashSet<Long> other;
            boolean pending;

            long count() {
                long c = 0;
                for (long w : mask) c += Long.bitCount(w);
                return c + (other == null ? 0 : other.size());
            }
        }

        private transient HashMap<Long, Group> groups;
        private transient ArrayList<Long> changedGroups;
        private transient OwnedState st;

        @Override
        public void initializeState(StateInitializationContext ctx) throws Exception {
            super.initializeState(ctx);
            groups = new HashMap<>();
            changedGroups = new ArrayList<>();
            st = OwnedState.create(this, "agg", new OwnedState.Codec() {
                @Override
                public boolean write(int kg, long part, long id, DataOutputView o) throws IOException {
                    Group g = groups.get(id);
                    if (g == null) return false;
                    for (long w : g.mask) o.writeLong(w);
                    int n = g.other == null ? 0 : g.other.size();
                    o.writeInt(n);
                    if (n > 0) for (long z : g.other) o.writeLong(z);
                    return true;
                }

                @Override
                public void read(int kg, long part, long id, DataInputView in) throws IOException {
                    Group g = new Group();
                    for (int i = 0; i < 5; i++) g.mask[i] = in.readLong();
                    int n = in.readInt();
                    if (n > 0) {
                        g.other = new HashSet<>();
                        for (int i = 0; i < n; i++) g.other.add(in.readLong());
                    }
                    groups.put(id, g);
                }
            });
        }

        @Override
        public void processElement(StreamRecord<Tuple2<Long, Long>> r) {
            long key = r.getValue().f0;
            long z = r.getValue().f1;
            Group g = groups.get(key);
            boolean changed = false;
            if (g == null) {
                g = new Group();
                groups.put(key, g);
                changed = true;
            }
            if (z != Long.MIN_VALUE) {
                if (z >= 0 && z < 319) {
                    long w = 1L << (z & 63);
                    int i = (int) (z >> 6);
                    if ((g.mask[i] & w) == 0) {
                        g.mask[i] |= w;
                        changed = true;
                    }
                } else {
                    if (g.other == null) g.other = new HashSet<>();
                    changed |= g.other.add(z);
                }
            }
            if (changed) {
                st.changed(0, key);
                if (!g.pending) {
                    g.pending = true;
                    changedGroups.add(key);
                }
            }
        }

        private void emitChanged() {
            for (Long key : changedGroups) {
                Group g = groups.get(key);
                g.pending = false;
                int zone = (int) (key >> 32);
                int day = (int) (long) key;
                GenericRowData row = new GenericRowData(3);
                row.setField(0, zone == NULL_INT ? null : (Long) (long) zone);
                row.setField(1, day == NULL_INT ? null : StringData.fromString(LocalDate.ofEpochDay(day).toString()));
                row.setField(2, g.count());
                output.collect(new StreamRecord<>(row));
            }
            changedGroups.clear();
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            emitChanged();
            super.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public void snapshotState(StateSnapshotContext ctx) throws Exception {
            super.snapshotState(ctx);
            st.snapshot();
        }

        @Override
        public void endInput() {
            emitChanged();
        }
    }
}
