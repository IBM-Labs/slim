// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

/**
 * Pre-shuffle filter chained to the source: within a batch, keeps only the latest bid (greatest dateTime, later
 * arrival on ties) per (bidder, auction); the others cannot be the key's last row. Holds no state across checkpoints:
 * flushes on a record count, on every watermark, before a checkpoint barrier and at the end of input.
 */
final class PreDedup extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData>, BoundedOneInput {
    private static final int BATCH = 16384;
    private static final int CAP = 65536;
    private static final int MASK = CAP - 1;

    private final long[] ka = new long[CAP], kb = new long[CAP], dts = new long[CAP];
    private final boolean[] used = new boolean[CAP];
    private final RowData[] rows = new RowData[CAP];
    private final int[] slots = new int[BATCH];
    private int n;
    private int seen;
    private transient TypeSerializer<RowData> ser;

    PreDedup() {
        
    }

    @Override
    public void open() throws Exception {
        super.open();
        ser = InternalTypeInfo.of(Plumbing.BID_TYPE).createSerializer(getExecutionConfig().getSerializerConfig());
    }

    @Override
    public void processElement(StreamRecord<RowData> r) {
        RowData b = r.getValue();
        long a = b.getLong(Plumbing.B_BIDDER);
        long c = b.getLong(Plumbing.B_AUCTION);
        long dt = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
        long h = (a * 0x9E3779B97F4A7C15L) ^ (c * 0xC2B2AE3D27D4EB4FL);
        int i = (int) (h ^ (h >>> 32)) & MASK;
        while (used[i]) {
            if (ka[i] == a && kb[i] == c) {
                if (dt >= dts[i]) {
                    dts[i] = dt;
                    rows[i] = copy(b);
                }
                count();
                return;
            }
            i = (i + 1) & MASK;
        }
        used[i] = true;
        ka[i] = a;
        kb[i] = c;
        dts[i] = dt;
        rows[i] = copy(b);
        slots[n++] = i;
        count();
    }

    private RowData copy(RowData b) {
        if (b instanceof org.apache.flink.table.data.GenericRowData) {
            org.apache.flink.table.data.GenericRowData g = (org.apache.flink.table.data.GenericRowData) b;
            int n = g.getArity();
            org.apache.flink.table.data.GenericRowData c = new org.apache.flink.table.data.GenericRowData(n);
            for (int k = 0; k < n; k++) {
                c.setField(k, g.getField(k));
            }
            return c;
        }
        return ser.copy(b);
    }

    private void count() {
        if (++seen >= BATCH) {
            flush();
        }
    }

    private void flush() {
        StreamRecord<RowData> rec = new StreamRecord<>(null);
        for (int k = 0; k < n; k++) {
            int i = slots[k];
            output.collect(rec.replace(rows[i]));
            rows[i] = null;
            used[i] = false;
        }
        n = 0;
        seen = 0;
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        flush();
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush();
    }

    @Override
    public void endInput() {
        flush();
    }
}
