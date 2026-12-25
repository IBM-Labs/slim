package exp2.candidate;

import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.InternalKeyContext;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.internal.InternalMapState;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.AbstractStreamOperatorV2;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * FIXED: do not modify (pinned like {@code Plumbing.java}). Incremental snapshots of operator-owned keyed state.
 *
 * <p>Your operator keeps its state in its own heap structures (primitive arrays, open-addressing tables, per-key
 * objects), which stay the primary store for processing. {@code OwnedState} makes them checkpointed, restorable and
 * rescalable without writing them in full at every checkpoint: you mark each entry you change, and at the checkpoint
 * only the entries changed since the previous checkpoint are written, batched, into Flink-managed keyed state
 * ({@code MapState} on the configured backend, ForSt), and the entries you no longer hold are deleted from it. ForSt
 * then uploads only what changed, as it does for stock Flink's state. On restore, at any parallelism, the entries of
 * the subtask's key groups are handed back to you to rebuild the heap structures. It is the only allowed way to
 * checkpoint operator-owned keyed state: raw keyed state and operator (list, union, broadcast) state are rejected by
 * the code scan.
 *
 * <p><b>Entries.</b> An entry is identified by two longs, {@code (part, id)}, within a key group: for example
 * {@code (0, auctionId)} for a per-key value, {@code (bidder, auction)} for a composite key, {@code (day, id)} for
 * per-day tables you drop a day at a time. Its value is whatever bytes your {@link Codec} writes for it (a struct, a
 * small collection, a mask). An entry belongs to one key group: the key group of the record whose processing created
 * it (Flink's key of the {@code keyBy}). The helper stores it there, so it moves with its key group on rescale.
 *
 * <p><b>Strings.</b> A key that is not a long (a channel name, a city) gets its long code from the helper's own
 * dictionary: {@link #code(String)} returns the string's code in the current key's key group (a new code the first
 * time, the same code ever after, also after any restore or rescale: the dictionary is checkpointed with its key
 * group), and {@link #string(long)} the string of a code (usable once {@code create} has returned). The dictionary only
 * grows. Codes from a pure function of the key (a parsed number, a fixed table) are fine too; any other dictionary of
 * your own on the heap is not checkpointed and breaks on restore (the acceptance test's restore and rescale tests catch
 * it; the code scan cannot).
 *
 * <p><b>Use</b> (in an {@link AbstractStreamOperator} after {@code keyBy}; a {@code KeyedProcessFunction} cannot use
 * it):
 *
 * <pre>{@code
 * // heap structure, e.g. id -> count per key group (any layout works)
 * private transient LongLongMap[] counts;           // index: keyGroup - st.keyGroups().getStartKeyGroup()
 * private transient OwnedState st;
 *
 * public void initializeState(StateInitializationContext ctx) throws Exception {
 *     super.initializeState(ctx);
 *     counts = ...;                                 // allocate the heap structures first: create() restores into them
 *     st = OwnedState.create(this, "counts", new OwnedState.Codec() {
 *         public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
 *             LongLongMap m = counts[kg - start];
 *             if (!m.contains(id)) return false;    // evicted: deleted from the snapshot
 *             out.writeLong(m.get(id));
 *             return true;
 *         }
 *         public void read(int kg, long part, long id, DataInputView in) throws IOException {
 *             counts[kg - start].put(id, in.readLong());
 *         }
 *     });
 * }
 * public void processElement(StreamRecord<Bid> r) throws Exception {
 *     long id = r.getValue().bidder;                // the record's key (the operator is keyed by bidder)
 *     counts[st.currentKeyGroup() - start].add(id, 1);
 *     st.changed(id);                               // one mark per update: O(1), repeated marks are free
 * }
 * public void snapshotState(StateSnapshotContext ctx) throws Exception {
 *     super.snapshotState(ctx);
 *     st.snapshot();                                // writes the changed entries; must run at every checkpoint
 * }
 * }</pre>
 *
 * <p><b>Rules.</b>
 * <ol>
 *   <li>Create it in {@code initializeState} (after {@code super.initializeState}), once per heap structure, with a
 *       name unique in the operator. Allocate the heap structures before: {@code create} restores into them.
 *   <li>Call {@link #changed(long, long)} after every change of an entry: insert, update, removal. While Flink has set
 *       the current key ({@code processElement}, a keyed timer's {@code onEventTime}), the entry is put in the current
 *       key's key group. Anywhere else ({@code processWatermark}, {@code endInput}, {@code prepareSnapshotPreBarrier},
 *       a sweep over your structures), name the key group: {@link #changedIn(int, long, long)}, with
 *       {@link #keyGroupOf(Object)} of the entry's key or the key group your table belongs to.
 *   <li>{@link Codec#write} must write the entry's <i>current</i> value, or return false if you no longer hold it.
 *       It runs at the checkpoint, once per changed entry, so the per-record path never serializes.
 *   <li>To delete a whole part at once (a closed day, a closed window), call {@link #dropPart(long)} (all key groups
 *       of the subtask) or {@link #dropPartIn(int, long)} instead of marking each entry: the part is cleared
 *       (batched) at the next checkpoint. Drop a part when your structure no longer holds any of its entries; an
 *       entry of the part you create again afterwards is marked as usual and kept.
 *   <li>Call {@link #snapshot()} in {@code snapshotState(StateSnapshotContext)} (after the barrier went downstream)
 *       or in {@code prepareSnapshotPreBarrier}. Pending results not yet emitted must be in the entries too, or be
 *       emitted in {@code prepareSnapshotPreBarrier}, as before.
 *   <li>Restore calls {@link Codec#read} once per stored entry of the subtask's key groups, in increasing
 *       {@code part} (signed) order within a key group. Rebuild derived structures (indexes, timers' companions) there
 *       or right after {@code create} returns.
 * </ol>
 *
 * <p>Storage (as Flink's changelog state backend: a log plus periodic materialization): per checkpoint, each key
 * group with changes gets ONE appended segment in managed keyed state (a {@code MapState} entry: the changed entries'
 * values, the deletions and the part drops, encoded compactly); a restore replays the key group's base and segments
 * in order. When a key group's segments since its base exceed the base's size ({@link #COMPACT_FACTOR}, staggered
 * by up to 2x across key groups), the checkpoint merges them into a new base (the live entries only) and drops the
 * segments, so the managed state and the restore cost stay within about three times the live state. The fixed
 * plumbing can switch a job to full bases at every checkpoint (managed state = the live entries exactly, for the
 * benchmark's state measurement at the end of its warm-up): {@link #FULL_BASE_PARAM} in the global job parameters,
 * set by {@code Plumbing.events} for {@code --state-full-base true} in the warm-up job; never set it yourself.
 *
 * <p><b>Metrics</b> (per subtask, in the operator's metric group {@code ownedState.<name>}; no per-record cost):
 * {@code liveBytesAtRestore}, the exact size of the live entries the subtask restored (each key group's log merged,
 * encoded as one base: the live state of the checkpoint it restored from; 0 without a restore), and
 * {@code storedBytes}, the bytes the subtask's bases and segments hold after its last checkpoint. The benchmark
 * harness sums {@code liveBytesAtRestore} over the measured job's subtasks: the live state at the end of the warm-up.
 *
 * <p>Cost: {@code changed} is a hash-set insert of the pair (no allocation once the set has grown); the checkpoint
 * does one {@code write} per changed entry and one state-backend put per touched key group; memory is the heap
 * structures plus about 24 bytes per entry changed since the last checkpoint. The managed copy lives in ForSt (on
 * disk), not on the heap. Managed keyed state you keep in Flink directly ({@code ValueState}, {@code MapState},
 * timers) can be mixed with it in the same operator.
 */
public final class OwnedState {

    /** How your heap structure writes and reads back one entry. */
    public interface Codec {
        /**
         * Writes the current value of entry {@code (part, id)} of key group {@code keyGroup} and returns true; returns
         * false if your structure no longer holds the entry (it is then deleted from the managed copy).
         */
        boolean write(int keyGroup, long part, long id, DataOutputView out) throws IOException;

        /** On restore: puts entry {@code (part, id)} of key group {@code keyGroup}, as written by write, back. */
        void read(int keyGroup, long part, long id, DataInputView in) throws IOException;
    }

    /** A key group's base is rewritten when its segments since the base exceed this factor times the base size. */
    static final double COMPACT_FACTOR = 1.0;
    /** Bases smaller than this count as this size for the compaction rule (no rewrite storms of tiny key groups). */
    static final int COMPACT_MIN_BYTES = Integer.getInteger("exp2.ownedstate.compact-min-bytes", 64 << 10);
    /** Segment records: a part switch, an entry's value, an entry's deletion, a part drop. */
    private static final byte T_PART = 1, T_PUT = 2, T_DEL = 3, T_DROP = 4, T_DICT = 5;
    /** Global job parameter (set by the fixed plumbing only): "true" = a full base at every checkpoint. */
    public static final String FULL_BASE_PARAM = "exp2.ownedstate.full-base";
    /** A string code: the key group in the bits above DICT_SHIFT, the string's number in its key group below. */
    private static final int DICT_SHIFT = 40;

    private final KeyedStateBackend<Object> backend;
    private final InternalKeyContext<Object> keyContext;
    private final TypeSerializer<Object> keySerializer;
    private final InternalMapState<Object, Long, Long, byte[]> map;
    private final Codec codec;
    private final String name;
    private final int maxParallelism;
    private final KeyGroupRange range;
    private final int start;
    /** Per local key group: the key all its entries are stored under (any key of that key group, fixed). */
    private final Object[] reps;
    private final PairSet[] dirty;
    private final PairSet[] drops;
    private final DataOutputSerializer out = new DataOutputSerializer(256);
    private final DataInputDeserializer in = new DataInputDeserializer();
    /** The segment being encoded. */
    private final DataOutputSerializer seg = new DataOutputSerializer(1 << 16);
    /** Per local key group: next segment number, bytes of its base, bytes of its segments since the base. */
    private final long[] nextSeq, baseBytes, logBytes;
    /** Per local key group: the dictionary (string -> code, number -> string) and its first number not yet written. */
    private final HashMap<String, Long>[] dictCodes;
    private final ArrayList<String>[] dictStrings;
    private final int[] dictWritten;
    private final boolean fullBase;
    /** Keys of the job's key type, for key groups no record has reached (null: not derivable for this key type). */
    private final java.util.function.LongFunction<Object> keyGen;
    private boolean anyDirty;
    private long segments, compactions, segmentBytes, compactedBytes;
    /** Gauges (read by the metric threads): exact live bytes restored, bytes stored after the last checkpoint. */
    private volatile long liveBytesAtRestore, storedBytes;
    private int lastKg = -1;
    private long lastPart, lastId;
    private long restored, puts, deletes, dropped, totalPuts, totalDeletes;

    /** Creates the state of {@code op} (a keyed operator) called {@code name} and restores it into your structures. */
    public static OwnedState create(AbstractStreamOperator<?> op, String name, Codec codec) throws Exception {
        return new OwnedState(op.getKeyedStateBackend(), fullBase(op.getExecutionConfig()), name, codec)
            .metrics(op.getMetricGroup());
    }

    /** As {@link #create(AbstractStreamOperator, String, Codec)}, for a multi-input operator. */
    public static OwnedState create(AbstractStreamOperatorV2<?> op, String name, Codec codec) throws Exception {
        return new OwnedState(op.getKeyedStateBackend(), fullBase(op.getExecutionConfig()), name, codec)
            .metrics(op.getMetricGroup());
    }

    private OwnedState metrics(org.apache.flink.metrics.MetricGroup g) {
        if (g != null) {
            org.apache.flink.metrics.MetricGroup m = g.addGroup("ownedState").addGroup(name);
            m.gauge("liveBytesAtRestore", (org.apache.flink.metrics.Gauge<Long>) () -> liveBytesAtRestore);
            m.gauge("storedBytes", (org.apache.flink.metrics.Gauge<Long>) () -> storedBytes);
        }
        return this;
    }

    private static boolean fullBase(org.apache.flink.api.common.ExecutionConfig c) {
        org.apache.flink.api.common.ExecutionConfig.GlobalJobParameters g = c == null ? null : c.getGlobalJobParameters();
        return g != null && "true".equals(g.toMap().get(FULL_BASE_PARAM));
    }

    @SuppressWarnings("unchecked")
    private OwnedState(KeyedStateBackend<?> b, boolean fullBase, String name, Codec codec) throws Exception {
        if (b == null) {
            throw new IllegalStateException("OwnedState needs a keyed operator (applied after keyBy), created in "
                + "initializeState after super.initializeState");
        }
        if (!(b instanceof InternalKeyContext)) {
            throw new IllegalStateException("OwnedState: unsupported keyed state backend " + b.getClass().getName());
        }
        this.backend = (KeyedStateBackend<Object>) b;
        this.keyContext = (InternalKeyContext<Object>) b;
        this.keySerializer = backend.getKeySerializer();
        this.codec = codec;
        this.name = name;
        this.maxParallelism = keyContext.getNumberOfKeyGroups();
        this.range = keyContext.getKeyGroupRange();
        this.start = range.getStartKeyGroup();
        int n = range.getNumberOfKeyGroups();
        this.reps = new Object[n];
        this.dirty = new PairSet[n];
        this.drops = new PairSet[n];
        this.nextSeq = new long[n];
        this.baseBytes = new long[n];
        this.logBytes = new long[n];
        this.dictCodes = new HashMap[n];
        this.dictStrings = new ArrayList[n];
        this.dictWritten = new int[n];
        this.fullBase = fullBase;
        this.keyGen = keyGenerator(keySerializer);
        if (keyGen == null) {
            org.slf4j.LoggerFactory.getLogger(OwnedState.class).warn("OwnedState {}: keys of type {} cannot be derived, "
                + "so changedIn/codeIn work only for key groups a record of this subtask has reached",
                name, keySerializer.getClass().getName());
        }
        this.map = (InternalMapState<Object, Long, Long, byte[]>) backend.getOrCreateKeyedState(
            LongSerializer.INSTANCE,
            new MapStateDescriptor<>(name, LongSerializer.INSTANCE, BytePrimitiveArraySerializer.INSTANCE));
        restore();
    }

    // ------------------------------------------------------------------------------------------------ the record path

    /** Marks entry {@code (0, id)} of the current key's key group as changed. */
    public void changed(long id) {
        changed(0L, id);
    }

    /** Marks entry {@code (part, id)} of the current key's key group as changed (inside processElement or a timer). */
    public void changed(long part, long id) {
        int kg = keyContext.getCurrentKeyGroupIndex();
        if (kg == lastKg && part == lastPart && id == lastId) {
            return;
        }
        int i = kg - start;
        if (i < 0 || i >= reps.length) {
            throw new IllegalStateException("OwnedState " + name + ": the current key's key group " + kg
                + " is not this subtask's; outside processElement or a keyed timer use changedIn(keyGroup, part, id)");
        }
        if (reps[i] == null) {
            reps[i] = keySerializer.copy(keyContext.getCurrentKey());
        }
        mark(i, part, id);
        lastKg = kg;
        lastPart = part;
        lastId = id;
    }

    /**
     * Marks entry {@code (part, id)} of key group {@code keyGroup} as changed (anywhere on the task thread, also for a
     * key group of this subtask that no record has reached yet, e.g. per-key-group metadata written at a checkpoint).
     */
    public void changedIn(int keyGroup, long part, long id) {
        int i = local(keyGroup);
        if (reps[i] == null) {
            reps[i] = keyOf(keyGroup);
        }
        mark(i, part, id);
    }

    /**
     * A key of key group {@code keyGroup} for a key group that has no stored key yet: the current key if it belongs to
     * it, else the first key of the job's key type that Flink routes there (v7.2.1: key groups no record reached yet
     * can be addressed too). Which key it is does not matter (it only names the key group's storage); it is kept.
     */
    private Object keyOf(int keyGroup) {
        Object cur = keyContext.getCurrentKey();
        if (cur != null && keyContext.getCurrentKeyGroupIndex() == keyGroup) {
            return keySerializer.copy(cur);
        }
        if (keyGen == null) {
            throw new IllegalStateException("OwnedState " + name + ": key group " + keyGroup + " has no record yet, "
                + "and keys of this job's key type (" + keySerializer.getClass().getSimpleName() + ") cannot be "
                + "derived; key the operator by Long, Integer, Short, String or a Tuple of these, or mark an entry of "
                + "the key group first while processing one of its records");
        }
        for (long c = 0; c < (1L << 24); c++) {
            Object k = keyGen.apply(c);
            if (KeyGroupRangeAssignment.assignToKeyGroup(k, maxParallelism) == keyGroup) {
                return k;
            }
        }
        throw new IllegalStateException("OwnedState " + name + ": no key found for key group " + keyGroup);
    }

    /** Candidate keys of the type {@code ser} serializes (the c-th, deterministic), or null if it is not supported. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static java.util.function.LongFunction<Object> keyGenerator(TypeSerializer<?> ser) {
        if (ser instanceof LongSerializer) {
            return c -> c;
        }
        if (ser instanceof org.apache.flink.api.common.typeutils.base.IntSerializer) {
            return c -> (int) c;
        }
        if (ser instanceof org.apache.flink.api.common.typeutils.base.ShortSerializer) {
            return c -> (short) c;
        }
        if (ser instanceof org.apache.flink.api.common.typeutils.base.StringSerializer) {
            return c -> Long.toString(c);
        }
        if (ser instanceof org.apache.flink.api.java.typeutils.runtime.TupleSerializer) {
            org.apache.flink.api.java.typeutils.runtime.TupleSerializer t =
                (org.apache.flink.api.java.typeutils.runtime.TupleSerializer) ser;
            TypeSerializer<?>[] fs = t.getFieldSerializers();
            java.util.function.LongFunction<Object>[] g = new java.util.function.LongFunction[fs.length];
            for (int f = 0; f < fs.length; f++) {
                g[f] = keyGenerator(fs[f]);
                if (g[f] == null) {
                    return null;
                }
            }
            return c -> {
                Object[] v = new Object[g.length];
                for (int f = 0; f < g.length; f++) {
                    v[f] = g[f].apply(f == 0 ? c : 0);
                }
                return t.createInstance(v);
            };
        }
        return null;
    }

    /** Deletes every entry of {@code part} in all key groups of this subtask, at the next {@link #snapshot()}. */
    public void dropPart(long part) {
        for (int i = 0; i < reps.length; i++) {
            if (reps[i] != null) {
                drop(i, part);
            }
        }
    }

    /** Deletes every entry of {@code part} in key group {@code keyGroup}, at the next {@link #snapshot()}. */
    public void dropPartIn(int keyGroup, long part) {
        int i = local(keyGroup);
        if (reps[i] != null) {
            drop(i, part);
        }
    }

    /**
     * The code of {@code s} in the current key's key group (inside processElement or a keyed timer): new the first
     * time, the same ever after, also across restores and rescales. Codes are distinct across key groups.
     */
    public long code(String s) {
        int kg = keyContext.getCurrentKeyGroupIndex();
        int i = kg - start;
        if (i < 0 || i >= reps.length) {
            throw new IllegalStateException("OwnedState " + name + ": the current key's key group " + kg
                + " is not this subtask's; outside processElement or a keyed timer use codeIn(keyGroup, s)");
        }
        if (reps[i] == null) {
            reps[i] = keySerializer.copy(keyContext.getCurrentKey());
        }
        return intern(i, kg, s);
    }

    /** As {@link #code(String)}, in key group {@code keyGroup} (anywhere on the task thread). */
    public long codeIn(int keyGroup, String s) {
        int i = local(keyGroup);
        if (reps[i] == null) {
            reps[i] = keyOf(keyGroup);
        }
        return intern(i, keyGroup, s);
    }

    /** The string of a code from {@link #code(String)}, or null if it is not one of this subtask's codes. */
    public String string(long code) {
        int kg = (int) (code >>> DICT_SHIFT), i = kg - start;
        if (code < 0 || i < 0 || i >= reps.length || dictStrings[i] == null) {
            return null;
        }
        long n = code & ((1L << DICT_SHIFT) - 1);
        return n < dictStrings[i].size() ? dictStrings[i].get((int) n) : null;
    }

    private long intern(int i, int kg, String s) {
        HashMap<String, Long> m = dictCodes[i];
        if (m == null) {
            m = dictCodes[i] = new HashMap<>();
            dictStrings[i] = new ArrayList<>();
        }
        Long c = m.get(s);
        if (c == null) {
            c = ((long) kg << DICT_SHIFT) | dictStrings[i].size();
            m.put(s, c);
            dictStrings[i].add(s);
            anyDirty = true;
        }
        return c;
    }

    /** The key group of the current key (inside processElement or a keyed timer). */
    public int currentKeyGroup() {
        return keyContext.getCurrentKeyGroupIndex();
    }

    /** The key group Flink routes {@code key} (a key of the operator's keyBy) to. */
    public int keyGroupOf(Object key) {
        return KeyGroupRangeAssignment.assignToKeyGroup(key, maxParallelism);
    }

    /** This subtask's key groups. */
    public KeyGroupRange keyGroups() {
        return range;
    }

    // ------------------------------------------------------------------------------------------------- the checkpoint

    /**
     * Writes the entries changed since the last call into the managed state (batched), deletes the ones you no
     * longer hold and the dropped parts. Call it at every checkpoint, in snapshotState or prepareSnapshotPreBarrier.
     */
    public void snapshot() throws Exception {
        puts = 0;
        deletes = 0;
        dropped = 0;
        lastKg = -1;
        if (!anyDirty && !(fullBase && anyLog())) {
            return;
        }
        Object prev = keyContext.getCurrentKey();
        map.setCurrentNamespace(0L);
        for (int i = 0; i < reps.length; i++) {
            PairSet d = dirty[i], x = drops[i];
            int newDict = dictStrings[i] == null ? 0 : dictStrings[i].size() - dictWritten[i];
            boolean toBase = fullBase && logBytes[i] > 0;
            if ((d == null || d.n == 0) && (x == null || x.n == 0) && newDict == 0 && !toBase) {
                continue;
            }
            int kg = start + i;
            int records = 0;
            seg.clear();
            for (int j = dictWritten[i]; j < dictWritten[i] + newDict; j++) {
                writeDict(seg, j, dictStrings[i].get(j));
                records++;
            }
            dictWritten[i] += newDict;
            if (x != null && x.n > 0) {
                x.sort();
                for (int j = 0; j < x.n; j++) {
                    seg.writeByte(T_DROP);
                    writeVarLong(seg, zigzag(x.parts[j]));
                    dropped++;
                    records++;
                }
            }
            if (d != null && d.n > 0) {
                d.sort();
                long part = 0, prevId = 0;
                boolean partDropped = false;
                for (int j = 0; j < d.n; j++) {
                    if (j == 0 || d.parts[j] != part) {
                        part = d.parts[j];
                        prevId = 0;
                        partDropped = x != null && x.containsPart(part);
                        seg.writeByte(T_PART);
                        writeVarLong(seg, zigzag(part));
                    }
                    long id = d.ids[j];
                    out.clear();
                    if (codec.write(kg, part, id, out)) {
                        seg.writeByte(T_PUT);
                        writeVarLong(seg, zigzag(id - prevId));
                        writeVarLong(seg, out.length());
                        seg.write(out.getSharedBuffer(), 0, out.length());
                        puts++;
                    } else if (!partDropped) {
                        seg.writeByte(T_DEL);
                        writeVarLong(seg, zigzag(id - prevId));
                        deletes++;
                    } else {
                        continue;
                    }
                    prevId = id;
                    records++;
                }
                d.clear();
            }
            if (x != null) {
                x.clear();
            }
            if (records == 0 && !toBase) {
                continue;
            }
            backend.setCurrentKeyAndKeyGroup(reps[i], kg);
            byte[] segment = records == 0 ? null : seg.getCopyOfBuffer();
            if (segment != null) {
                segments++;
                segmentBytes += segment.length;
            }
            if (fullBase) {
                // full-base mode: the key group's state is exactly its live entries after every checkpoint
                compact(i, segment);
                continue;
            }
            // the threshold differs by up to 2x between key groups, so that key groups growing alike do not all
            // rewrite their bases at the same checkpoint
            double stagger = 1 + (kg & 7) / 8.0;
            if (logBytes[i] + segment.length > COMPACT_FACTOR * stagger * Math.max(baseBytes[i], COMPACT_MIN_BYTES)) {
                compact(i, segment);
            } else {
                map.put(nextSeq[i]++, segment);
                logBytes[i] += segment.length;
            }
        }
        anyDirty = false;
        storedBytes = sum(baseBytes) + sum(logBytes);
        totalPuts += puts;
        totalDeletes += deletes;
        if (prev != null) {
            backend.setCurrentKey(prev);
        }
    }

    private boolean anyLog() {
        for (long l : logBytes) {
            if (l > 0) {
                return true;
            }
        }
        return false;
    }

    private static void writeDict(DataOutputSerializer o, long number, String s) throws IOException {
        byte[] u = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        o.writeByte(T_DICT);
        writeVarLong(o, number);
        writeVarLong(o, u.length);
        o.write(u);
    }

    /** Entries written by the last {@link #snapshot()}. */
    public long lastPuts() {
        return puts;
    }

    /** Entries deleted by the last {@link #snapshot()} (dropped parts not counted). */
    public long lastDeletes() {
        return deletes;
    }

    /** Parts dropped (per key group) by the last {@link #snapshot()}. */
    public long lastDroppedParts() {
        return dropped;
    }

    /** Entries written and deleted by all snapshots of this operator instance, and entries restored. */
    public long[] totals() {
        return new long[] {totalPuts, totalDeletes, restored};
    }

    // ------------------------------------------------------------------------------------------------------ internals

    private int local(int keyGroup) {
        int i = keyGroup - start;
        if (i < 0 || i >= reps.length) {
            throw new IllegalArgumentException("OwnedState " + name + ": key group " + keyGroup + " is not in "
                + range);
        }
        return i;
    }

    private void mark(int i, long part, long id) {
        PairSet s = dirty[i];
        if (s == null) {
            s = dirty[i] = new PairSet();
        }
        s.add(part, id);
        anyDirty = true;
    }

    private void drop(int i, long part) {
        PairSet s = drops[i];
        if (s == null) {
            s = drops[i] = new PairSet();
        }
        s.add(part, 0L);
        anyDirty = true;
    }

    /**
     * Materializes key group i (the current key is its representative): its stored segments, then {@code extra},
     * merged into one base of the live entries, replacing them.
     */
    private void compact(int i, byte[] extra) throws Exception {
        List<byte[]> segs = stored();
        if (extra != null) {
            segs.add(extra);
        }
        Live live = merge(segs);
        map.clear();
        byte[] base = live.encode(seg);
        if (base.length > 0) {
            map.put(nextSeq[i]++, base);
        }
        baseBytes[i] = base.length;
        logBytes[i] = 0;
        compactions++;
        compactedBytes += base.length;
    }

    /** The segments stored for the current key, in order. */
    private List<byte[]> stored() throws Exception {
        ArrayList<Map.Entry<Long, byte[]>> es = new ArrayList<>();
        for (Map.Entry<Long, byte[]> e : map.entries()) {
            es.add(Map.entry(e.getKey(), e.getValue()));
        }
        es.sort(Map.Entry.comparingByKey());
        ArrayList<byte[]> out = new ArrayList<>(es.size() + 1);
        for (Map.Entry<Long, byte[]> e : es) {
            out.add(e.getValue());
        }
        return out;
    }

    private void restore() throws Exception {
        List<Tuple2<Object, Long>> kns;
        try (Stream<Tuple2<Object, Long>> s = backend.getKeysAndNamespaces(name)) {
            kns = s.map(t -> Tuple2.of(keySerializer.copy(t.f0), t.f1)).collect(Collectors.toList());
        }
        if (kns.isEmpty()) {
            return;
        }
        ArrayList<long[]> order = new ArrayList<>(kns.size());
        for (int j = 0; j < kns.size(); j++) {
            int kg = KeyGroupRangeAssignment.assignToKeyGroup(kns.get(j).f0, maxParallelism);
            if (range.contains(kg)) {
                order.add(new long[] {kg, j});
            }
        }
        order.sort((a, b) -> Long.compare(a[0], b[0]));
        Object prev = keyContext.getCurrentKey();
        for (long[] o : order) {
            int kg = (int) o[0];
            Tuple2<Object, Long> kn = kns.get((int) o[1]);
            int i = kg - start;
            if (reps[i] == null) {
                reps[i] = kn.f0;
            } else if (!reps[i].equals(kn.f0)) {
                throw new IllegalStateException("OwnedState " + name + ": key group " + kg + " stored under two keys");
            }
            backend.setCurrentKeyAndKeyGroup(kn.f0, kg);
            map.setCurrentNamespace(kn.f1);
            long seqMax = -1;
            for (Long k : map.keys()) {
                seqMax = Math.max(seqMax, k);
            }
            List<byte[]> segs = stored();
            long total = 0;
            for (byte[] b : segs) {
                total += b.length;
            }
            Live live = merge(segs);
            // the dictionary first, then the entries in increasing (part, id) order
            if (live.dictN > 0) {
                dictCodes[i] = new HashMap<>();
                dictStrings[i] = new ArrayList<>();
                for (int j = 0; j < live.dictN; j++) {
                    String str = new String(live.buf[live.dictRec[j]], live.off[live.dictRec[j]], live.len[live.dictRec[j]],
                        java.nio.charset.StandardCharsets.UTF_8);
                    if (live.dictNum[j] != dictStrings[i].size()) {
                        throw new IllegalStateException("OwnedState " + name + ": dictionary of key group " + kg
                            + " has a gap at " + dictStrings[i].size());
                    }
                    dictCodes[i].put(str, ((long) kg << DICT_SHIFT) | live.dictNum[j]);
                    dictStrings[i].add(str);
                }
                dictWritten[i] = live.dictN;
            }
            for (int j = 0; j < live.n; j++) {
                in.setBuffer(live.buf[live.vals[j]], live.off[live.vals[j]], live.len[live.vals[j]]);
                codec.read(kg, live.parts[j], live.ids[j], in);
                restored++;
            }
            nextSeq[i] = seqMax + 1;
            baseBytes[i] = live.encodedSize();
            liveBytesAtRestore += baseBytes[i];
            logBytes[i] = Math.max(0, total - baseBytes[i]);
        }
        storedBytes = sum(baseBytes) + sum(logBytes);
        if (prev != null) {
            backend.setCurrentKey(prev);
        }
    }

    // ------------------------------------------------------------------------------------------- segment encoding

    private static long zigzag(long v) {
        return (v << 1) ^ (v >> 63);
    }

    private static long unzigzag(long v) {
        return (v >>> 1) ^ -(v & 1);
    }

    private static void writeVarLong(DataOutputSerializer o, long v) throws IOException {
        while ((v & ~0x7FL) != 0) {
            o.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        o.writeByte((int) v);
    }

    /** The live entries of a sequence of segments: the last record of each (part, id), unless deleted or dropped. */
    static Live merge(List<byte[]> segs) {
        Live r = new Live();
        PairSet last = new PairSet();
        HashMap<Long, Integer> dropAt = new HashMap<>();
        int order = 0;
        long[] pos = new long[1];
        for (byte[] b : segs) {
            int p = 0;
            long part = 0, id = 0;
            while (p < b.length) {
                byte t = b[p++];
                pos[0] = p;
                if (t == T_PART) {
                    part = unzigzag(readVarLong(b, pos));
                    id = 0;
                } else if (t == T_DROP) {
                    dropAt.put(unzigzag(readVarLong(b, pos)), order++);
                } else if (t == T_DICT) {
                    long num = readVarLong(b, pos);
                    int len = (int) readVarLong(b, pos);
                    r.dict(num, r.record(b, (int) pos[0], len, order++));
                    pos[0] += len;
                } else if (t == T_PUT || t == T_DEL) {
                    id += unzigzag(readVarLong(b, pos));
                    int len = -1, off = 0;
                    if (t == T_PUT) {
                        len = (int) readVarLong(b, pos);
                        off = (int) pos[0];
                        pos[0] += len;
                    }
                    last.put(part, id, r.record(b, off, len, order++));
                } else {
                    throw new IllegalStateException("OwnedState: corrupt segment (record type " + t + ")");
                }
                p = (int) pos[0];
            }
        }
        for (int j = 0; j < last.n; j++) {
            int rec = last.vals[j];
            Integer d = dropAt.get(last.parts[j]);
            if (r.len[rec] >= 0 && (d == null || d < r.order[rec])) {
                r.add(last.parts[j], last.ids[j], rec);
            }
        }
        r.sort();
        r.sortDict();
        return r;
    }

    private static long readVarLong(byte[] b, long[] pos) {
        int p = (int) pos[0];
        long v = 0;
        int sh = 0;
        byte c;
        do {
            c = b[p++];
            v |= (long) (c & 0x7F) << sh;
            sh += 7;
        } while (c < 0);
        pos[0] = p;
        return v;
    }

    /** Records of a merge (value references into the segments) and the live entries, sorted by (part, id). */
    static final class Live {
        byte[][] buf = new byte[16][];
        int[] off = new int[16], len = new int[16], order = new int[16];
        int recs;
        long[] parts = new long[16], ids = new long[16];
        int[] vals = new int[16];
        int n;
        /** Dictionary records: string number, record index; sorted by number. */
        long[] dictNum = new long[4];
        int[] dictRec = new int[4];
        int dictN;

        void dict(long num, int rec) {
            if (dictN == dictNum.length) {
                dictNum = Arrays.copyOf(dictNum, dictN * 2);
                dictRec = Arrays.copyOf(dictRec, dictN * 2);
            }
            dictNum[dictN] = num;
            dictRec[dictN++] = rec;
        }

        void sortDict() {
            PairSet s = new PairSet();
            s.parts = dictNum;
            s.ids = new long[dictNum.length];
            s.vals = dictRec;
            s.n = dictN;
            s.sort();
            // a number recorded twice (it cannot happen: numbers only grow) keeps one copy
            int w = 0;
            for (int j = 0; j < dictN; j++) {
                if (w == 0 || dictNum[w - 1] != dictNum[j]) {
                    dictNum[w] = dictNum[j];
                    dictRec[w++] = dictRec[j];
                }
            }
            dictN = w;
        }

        int record(byte[] b, int o, int l, int ord) {
            if (recs == buf.length) {
                int c = recs * 2;
                buf = Arrays.copyOf(buf, c);
                off = Arrays.copyOf(off, c);
                len = Arrays.copyOf(len, c);
                order = Arrays.copyOf(order, c);
            }
            buf[recs] = b;
            off[recs] = o;
            len[recs] = l;
            order[recs] = ord;
            return recs++;
        }

        void add(long part, long id, int rec) {
            if (n == parts.length) {
                parts = Arrays.copyOf(parts, n * 2);
                ids = Arrays.copyOf(ids, n * 2);
                vals = Arrays.copyOf(vals, n * 2);
            }
            parts[n] = part;
            ids[n] = id;
            vals[n++] = rec;
        }

        void sort() {
            PairSet s = new PairSet();
            s.parts = parts;
            s.ids = ids;
            s.vals = vals;
            s.n = n;
            s.sort();
        }

        /** The size of {@link #encode}'s result (the live entries as one base), without encoding them. */
        long encodedSize() {
            long t = 0;
            for (int j = 0; j < dictN; j++) {
                t += 1 + varLen(dictNum[j]) + varLen(len[dictRec[j]]) + len[dictRec[j]];
            }
            long part = 0, prevId = 0;
            for (int j = 0; j < n; j++) {
                if (j == 0 || parts[j] != part) {
                    part = parts[j];
                    prevId = 0;
                    t += 1 + varLen(zigzag(part));
                }
                int rec = vals[j];
                t += 1 + varLen(zigzag(ids[j] - prevId)) + varLen(len[rec]) + len[rec];
                prevId = ids[j];
            }
            return t;
        }

        private static int varLen(long v) {
            int k = 1;
            while ((v & ~0x7FL) != 0) {
                v >>>= 7;
                k++;
            }
            return k;
        }

        /** The live entries as one segment (a base). */
        byte[] encode(DataOutputSerializer o) throws IOException {
            o.clear();
            for (int j = 0; j < dictN; j++) {
                o.writeByte(T_DICT);
                writeVarLong(o, dictNum[j]);
                writeVarLong(o, len[dictRec[j]]);
                o.write(buf[dictRec[j]], off[dictRec[j]], len[dictRec[j]]);
            }
            long part = 0, prevId = 0;
            for (int j = 0; j < n; j++) {
                if (j == 0 || parts[j] != part) {
                    part = parts[j];
                    prevId = 0;
                    o.writeByte(T_PART);
                    writeVarLong(o, zigzag(part));
                }
                int rec = vals[j];
                o.writeByte(T_PUT);
                writeVarLong(o, zigzag(ids[j] - prevId));
                writeVarLong(o, len[rec]);
                o.write(buf[rec], off[rec], len[rec]);
                prevId = ids[j];
            }
            return o.getCopyOfBuffer();
        }
    }

    private static long sum(long[] v) {
        long t = 0;
        for (long x : v) {
            t += x;
        }
        return t;
    }

    /**
     * Segments written, compactions (base rewrites) and their bytes by this operator instance; bytes now stored in
     * bases and in segments since them (tests).
     */
    long[] internals() {
        return new long[] {segments, segmentBytes, compactions, compactedBytes, sum(baseBytes), sum(logBytes),
            liveBytesAtRestore, storedBytes};
    }

    /** A set of (part, id) pairs: open addressing over insertion-ordered arrays. */
    static final class PairSet {
        long[] parts = new long[16];
        long[] ids = new long[16];
        /** A value per pair (merge only; see put). */
        int[] vals = new int[16];
        int n;
        /** Slot -> index + 1 (0 = free). */
        int[] tab = new int[32];

        private static int hash(long part, long id) {
            long h = (id * 0x9E3779B97F4A7C15L) ^ (part * 0xC2B2AE3D27D4EB4FL);
            return (int) (h ^ (h >>> 31));
        }

        void add(long part, long id) {
            int m = tab.length - 1;
            int s = hash(part, id) & m;
            int t;
            while ((t = tab[s]) != 0) {
                if (ids[t - 1] == id && parts[t - 1] == part) {
                    return;
                }
                s = (s + 1) & m;
            }
            if (n == ids.length) {
                ids = Arrays.copyOf(ids, n * 2);
                parts = Arrays.copyOf(parts, n * 2);
            }
            ids[n] = id;
            parts[n] = part;
            tab[s] = ++n;
            if (n * 2 > tab.length) {
                rehash(tab.length * 2);
            }
        }

        /** Sets the value of a pair, adding the pair if new. */
        void put(long part, long id, int val) {
            int m = tab.length - 1;
            int s = hash(part, id) & m;
            int t;
            while ((t = tab[s]) != 0) {
                if (ids[t - 1] == id && parts[t - 1] == part) {
                    vals[t - 1] = val;
                    return;
                }
                s = (s + 1) & m;
            }
            if (n == ids.length) {
                ids = Arrays.copyOf(ids, n * 2);
                parts = Arrays.copyOf(parts, n * 2);
            }
            if (n == vals.length) {
                vals = Arrays.copyOf(vals, ids.length);
            }
            ids[n] = id;
            parts[n] = part;
            vals[n] = val;
            tab[s] = ++n;
            if (n * 2 > tab.length) {
                rehash(tab.length * 2);
            }
        }

        boolean containsPart(long part) {
            for (int j = 0; j < n; j++) {
                if (parts[j] == part) {
                    return true;
                }
            }
            return false;
        }

        private void rehash(int cap) {
            tab = new int[cap];
            int m = cap - 1;
            for (int j = 0; j < n; j++) {
                int s = hash(parts[j], ids[j]) & m;
                while (tab[s] != 0) {
                    s = (s + 1) & m;
                }
                tab[s] = j + 1;
            }
        }

        /** Sorts the pairs by (part, id); the hash index is invalid until clear(). */
        void sort() {
            boolean sorted = true;
            for (int j = 1; j < n && sorted; j++) {
                sorted = parts[j - 1] < parts[j] || parts[j - 1] == parts[j] && ids[j - 1] <= ids[j];
            }
            if (!sorted) {
                quicksort(0, n - 1);
            }
        }

        private void quicksort(int lo, int hi) {
            while (hi - lo > 16) {
                int mid = (lo + hi) >>> 1;
                long pp = parts[mid], pi = ids[mid];
                int i = lo, j = hi;
                while (i <= j) {
                    while (less(parts[i], ids[i], pp, pi)) {
                        i++;
                    }
                    while (less(pp, pi, parts[j], ids[j])) {
                        j--;
                    }
                    if (i <= j) {
                        swap(i++, j--);
                    }
                }
                if (j - lo < hi - i) {
                    quicksort(lo, j);
                    lo = i;
                } else {
                    quicksort(i, hi);
                    hi = j;
                }
            }
            for (int i = lo + 1; i <= hi; i++) {
                for (int j = i; j > lo && less(parts[j], ids[j], parts[j - 1], ids[j - 1]); j--) {
                    swap(j, j - 1);
                }
            }
        }

        private static boolean less(long p1, long i1, long p2, long i2) {
            return p1 < p2 || p1 == p2 && i1 < i2;
        }

        private void swap(int a, int b) {
            long t = parts[a];
            parts[a] = parts[b];
            parts[b] = t;
            t = ids[a];
            ids[a] = ids[b];
            ids[b] = t;
            if (vals.length > Math.max(a, b)) {
                int v = vals[a];
                vals[a] = vals[b];
                vals[b] = v;
            }
        }

        /** Empties the set; shrinks it if it is far larger than this round needed. */
        void clear() {
            if (tab.length > 1024 && n * 8 < tab.length) {
                int cap = Math.max(32, Integer.highestOneBit(Math.max(1, n)) << 2);
                tab = new int[cap];
                ids = new long[cap / 2];
                parts = new long[cap / 2];
                vals = new int[16];
            } else {
                Arrays.fill(tab, 0);
            }
            n = 0;
        }
    }
}
