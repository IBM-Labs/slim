package exp1.example;

import exp2.candidate.OwnedState;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;

/**
 * EXAMPLE of an operator that keeps its own in-memory structures and checkpoints them through the fixed
 * {@link OwnedState} helper. It counts records per Long key and emits "key=count" (an upsert: the latest count of a
 * key) for the keys that changed, before every checkpoint barrier and at end of input. The structure here (one
 * HashMap per key group) is only an illustration of the API; any heap layout works.
 *
 * <p>Use it after a keyBy: {@code stream.keyBy(k -> k).transform("count", Types.STRING, new OwnedStateCounter())}.
 *
 * <ol>
 *   <li>Allocate the heap structures in {@code initializeState}, then create the OwnedState: it restores the entries
 *       of this subtask's key groups into them through {@code Codec.read}, at any parallelism.
 *   <li>Mark every change ({@code changed(id)}); at the checkpoint, {@code snapshot()} writes only the marked
 *       entries, through {@code Codec.write} (false: the entry is gone and is deleted).
 *   <li>Everything the operator needs to produce correct output must be in the entries, or be emitted before the
 *       barrier ({@code prepareSnapshotPreBarrier}): records after the last completed checkpoint are replayed after a
 *       failure. Here, pending output is emitted before every barrier, so the set of changed keys needs no state.
 * </ol>
 */
public final class OwnedStateCounter extends AbstractStreamOperator<String>
    implements OneInputStreamOperator<Long, String>, BoundedOneInput {

    /** One map per local key group, indexed by (keyGroup - start). */
    private transient HashMap<Long, Long>[] perGroup;
    private transient int start;
    private transient OwnedState st;
    /** Keys changed since the last emission (emitted before every barrier; not state). */
    private transient Set<Long> changed;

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
        changed = new HashSet<>();
        st = OwnedState.create(this, "counts", new OwnedState.Codec() {
            @Override
            public boolean write(int keyGroup, long part, long id, DataOutputView out) throws IOException {
                Long c = perGroup[keyGroup - start].get(id);
                if (c == null) {
                    return false;
                }
                out.writeLong(c);
                return true;
            }

            @Override
            public void read(int keyGroup, long part, long id, DataInputView in) throws IOException {
                perGroup[keyGroup - start].put(id, in.readLong());
            }
        });
    }

    @Override
    public void processElement(StreamRecord<Long> record) {
        long key = record.getValue();
        perGroup[st.currentKeyGroup() - start].merge(key, 1L, Long::sum);
        st.changed(key);
        changed.add(key);
    }

    private void emitChanged() {
        for (long key : changed) {
            output.collect(new StreamRecord<>(key + "=" + perGroup[st.keyGroupOf(key) - start].get(key)));
        }
        changed.clear();
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        emitChanged();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        st.snapshot();
    }

    @Override
    public void endInput() {
        emitChanged();
    }
}
