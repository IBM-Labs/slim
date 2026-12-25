package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.time.LocalDate;
import java.util.Map;

public final class T6Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"minute", "pu_zone", "pickups"},
        new LogicalType[] {Plumbing.varchar(), new BigIntType(), new BigIntType()});
    static final long DAY = 60_000L;
    static final int NULL_ZONE = Integer.MIN_VALUE;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        DataStream<RowData> events = Plumbing.events(env, a);
        DataStream<RowData> rows = events
            .flatMap(new Project()).returns(Types.LONG).name("project")
            .keyBy(k -> k, Types.LONG)
            .process(new Count()).returns(InternalTypeInfo.of(OUT)).name("count");
        Plumbing.sink(rows, OUT, new String[] {"minute", "pu_zone"}, a);
        env.execute(a.get("job-name"));
    }

    static final class Project implements FlatMapFunction<RowData, Long> {
        @Override
        public void flatMap(RowData r, Collector<Long> out) {
            if (r.getInt(Plumbing.EVENT_TYPE) != Plumbing.PICKUP) {
                return;
            }
            RowData p = r.getRow(Plumbing.PICKUP_ROW, 4);
            long day = Math.floorDiv(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond(), DAY);
            int zone = p.isNullAt(Plumbing.P_PU_ZONE) ? NULL_ZONE : (int) p.getLong(Plumbing.P_PU_ZONE);
            out.collect((day << 32) | (zone & 0xffffffffL));
        }
    }

    static final class Count extends KeyedProcessFunction<Long, Long, RowData> {
        private transient ValueState<Long> count;

        @Override
        public void open(OpenContext ctx) {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Types.LONG));
        }

        @Override
        public void processElement(Long k, Context ctx, Collector<RowData> out) throws Exception {
            long day = k >> 32;
            int zone = (int) (long) k;
            long last = (day + 1) * DAY - 1;
            if (last <= ctx.timerService().currentWatermark()) {
                throw new IllegalStateException("guard: pickup_bounded_disorder: pickup of day " + LocalDate.ofEpochDay(day)
                    + " zone " + zone + " at or behind the watermark " + ctx.timerService().currentWatermark()
                    + " after the day was closed");
            }
            Long c = count.value();
            long n = c == null ? 1 : c + 1;
            if (c == null) {
                ctx.timerService().registerEventTimeTimer(last);
            }
            count.update(n);
            out.collect(GenericRowData.of(StringData.fromString(java.time.LocalDateTime.ofEpochSecond(day * 60, 0, java.time.ZoneOffset.UTC).format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"))),
                zone == NULL_ZONE ? null : (long) zone, n));
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> out) {
            count.clear();
        }
    }
}
