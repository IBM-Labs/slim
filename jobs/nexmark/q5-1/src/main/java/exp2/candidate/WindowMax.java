// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;

/**
 * Keyed by window end: the window_join summary (maxn, auctions at maxn) merged over the subtasks' local partials
 * (keep the larger max, union on a tie); emits {auction, num} when the watermark passes the window end.
 */
final class WindowMax extends KeyedProcessFunction<Long, Tuple3<Long, Long, Long>, RowData> {
    private transient ValueState<Long> maxn;
    private transient ListState<Long> auctions;

    @Override
    public void open(OpenContext ctx) {
        maxn = getRuntimeContext().getState(new ValueStateDescriptor<>("maxn", Long.class));
        auctions = getRuntimeContext().getListState(new ListStateDescriptor<>("auctions", Long.class));
    }

    @Override
    public void processElement(Tuple3<Long, Long, Long> t, Context ctx, Collector<RowData> out) throws Exception {
        Long m = maxn.value();
        if (m == null) {
            ctx.timerService().registerEventTimeTimer(t.f0 - 1);
        }
        if (m == null || t.f1 > m) {
            maxn.update(t.f1);
            auctions.clear();
            auctions.add(t.f2);
        } else if (t.f1.longValue() == m.longValue()) {
            auctions.add(t.f2);
        }
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> out) throws Exception {
        Long m = maxn.value();
        if (m != null) {
            for (Long a : auctions.get()) out.collect(GenericRowData.of(a, m));
        }
        maxn.clear();
        auctions.clear();
    }
}
