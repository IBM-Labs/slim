// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Managed-state variant of SliceCounts: emits (window end, count, auction) for every auction of a closed window. */
final class SliceCountsManaged extends KeyedProcessFunction<Long, Tuple3<Long, Long, Integer>, Tuple3<Long, Long, Long>> {
    static final long SLICE = PreAgg.SLICE;
    private transient MapState<Long, Integer> counts;

    @Override
    public void open(OpenContext ctx) {
        counts = getRuntimeContext().getMapState(new MapStateDescriptor<>("c", Long.class, Integer.class));
    }

    @Override
    public void processElement(Tuple3<Long, Long, Integer> t, Context ctx, Collector<Tuple3<Long, Long, Long>> out)
            throws Exception {
        long wm = ctx.timerService().currentWatermark();
        long s = t.f1;
        boolean any = false;
        for (long e = (s + 1) * SLICE; e <= (s + 5) * SLICE; e += SLICE) {
            if (e - 1 > wm) {
                ctx.timerService().registerEventTimeTimer(e - 1);
                any = true;
            }
        }
        if (!any) return;
        Integer c = counts.get(s);
        counts.put(s, (c == null ? 0 : c) + t.f2);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<Tuple3<Long, Long, Long>> out) throws Exception {
        long e = ts + 1;
        long s0 = e / SLICE - 5;
        long n = 0;
        List<Long> dead = new ArrayList<>();
        for (Map.Entry<Long, Integer> en : counts.entries()) {
            long s = en.getKey();
            if (s >= s0 && s < s0 + 5) n += en.getValue();
            if ((s + 5) * SLICE <= e) dead.add(s);
        }
        if (n > 0) out.collect(new Tuple3<>(e, n, ctx.getCurrentKey()));
        for (Long s : dead) counts.remove(s);
    }
}
