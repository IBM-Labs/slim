// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;

import java.util.Arrays;

/** Keyed by window start: merges the subtasks' (max, auctions at max) and emits them when the window fires. */
final class HotItems extends KeyedProcessFunction<Long, Tuple3<Long, Long, long[]>, RowData> {
    private final TypeInformation<Tuple3<Long, Long, long[]>> type;
    private transient ValueState<Tuple3<Long, Long, long[]>> acc;

    HotItems(TypeInformation<Tuple3<Long, Long, long[]>> type) {
        this.type = type;
    }

    @Override
    public void open(org.apache.flink.api.common.functions.OpenContext ctx) {
        acc = getRuntimeContext().getState(new ValueStateDescriptor<>("acc", type));
    }

    @Override
    public void processElement(Tuple3<Long, Long, long[]> p, Context ctx, Collector<RowData> out) throws Exception {
        Tuple3<Long, Long, long[]> cur = acc.value();
        if (cur == null) {
            ctx.timerService().registerEventTimeTimer(p.f0 + AuctionBids.SIZE - 1);
            acc.update(Tuple3.of(p.f0, p.f1, p.f2.clone()));
        } else if (p.f1 > cur.f1) {
            acc.update(Tuple3.of(p.f0, p.f1, p.f2.clone()));
        } else if (p.f1.equals(cur.f1)) {
            long[] m = Arrays.copyOf(cur.f2, cur.f2.length + p.f2.length);
            System.arraycopy(p.f2, 0, m, cur.f2.length, p.f2.length);
            acc.update(Tuple3.of(cur.f0, cur.f1, m));
        }
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> out) throws Exception {
        Tuple3<Long, Long, long[]> cur = acc.value();
        if (cur == null) {
            return;
        }
        for (long a : cur.f2) {
            out.collect(GenericRowData.of(a, cur.f1));
        }
        acc.clear();
    }
}
