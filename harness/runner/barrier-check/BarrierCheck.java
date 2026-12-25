package exp2.harness;

import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.state.OperatorStateHandle;

import java.io.DataInputStream;
import java.io.FileInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public final class BarrierCheck {
    public static void main(String[] args) throws Exception {
        Path meta = Path.of(args[0]).resolve("_metadata");
        CheckpointMetadata m;
        try (DataInputStream in = new DataInputStream(new FileInputStream(meta.toFile()))) {
            m = Checkpoints.loadCheckpointMetadata(in, BarrierCheck.class.getClassLoader(), args[0]);
        }
        List<String> bad = new ArrayList<>();
        for (OperatorState op : m.getOperatorStates()) {
            String id = op.getOperatorID().toString();
            boolean fixed = op.getCoordinatorState() != null;
            for (OperatorSubtaskState st : op.getStates()) {
                for (OperatorStateHandle h : st.getManagedOperatorState()) {
                    for (var e : h.getStateNameToPartitionOffsets().entrySet()) {
                        String name = e.getKey();

                        if (name.equals("SourceReaderState") || name.startsWith("writer_raw_states")
                                || name.startsWith("streaming_committer_raw_states") || name.contains("kafka")) {
                            continue;
                        }
                        if (e.getValue().getOffsets().length > 0) {
                            bad.add(id + " managed operator state '" + name + "' (" + e.getValue().getOffsets().length + " entries)");
                        }
                    }
                }
                for (OperatorStateHandle h : st.getRawOperatorState()) {
                    if (h.getStateSize() > 0) {
                        bad.add(id + " raw operator state (" + h.getStateSize() + " bytes)");
                    }
                }
            }
        }
        if (bad.isEmpty()) {
            System.out.println("BARRIER OK: no non-keyed state outside the fixed source and sink");
        } else {
            System.out.println("NON-KEYED STATE AT BARRIER:");
            bad.stream().distinct().forEach(b -> System.out.println("  " + b));
            System.exit(1);
        }
    }
}
