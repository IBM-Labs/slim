// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;

import java.util.Arrays;

/**
 * Keyed by window start. Class window_max: merges the per-subtask partials {start, max, auction...} with the hot
 * summary (larger max wins, ties union) in managed state, and emits every tied auction once the watermark passes the
 * window end (all partials have arrived by then), then clears the state.
 */
final class HotMerge extends KeyedProcessFunction<Long, long[], RowData> {
    private transient ValueState<long[]> acc;

    @Override
    public void open(OpenContext ctx) {
        acc = getRuntimeContext().getState(
            new ValueStateDescriptor<>("hot", PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO));
    }

    @Override
    public void processElement(long[] p, Context ctx, Collector<RowData> out) throws Exception {
        long[] a = acc.value();
        if (a == null) {
            a = Arrays.copyOfRange(p, 1, p.length);
            ctx.timerService().registerEventTimeTimer(p[0] + SliceCount.SIZE - 1);
        } else if (p[1] > a[0]) {
            a = Arrays.copyOfRange(p, 1, p.length);
        } else if (p[1] == a[0]) {
            long[] b = Arrays.copyOf(a, a.length + p.length - 2);
            System.arraycopy(p, 2, b, a.length, p.length - 2);
            a = b;
        } else {
            return;
        }
        acc.update(a);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> out) throws Exception {
        long[] a = acc.value();
        if (a != null) {
            for (int i = 1; i < a.length; i++) {
                out.collect(GenericRowData.of(a[i], a[0]));
            }
            acc.clear();
        }
    }
}
