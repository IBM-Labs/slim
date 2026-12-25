package exp2.candidate;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Map;

public final class Y1Plain {
    static final StringData VIEW = StringData.fromString("view");

    public static DataStream<RowData> build(DataStream<RowData> events, Map<String, String> args) {
        return count(events.filter(e -> VIEW.equals(e.getString(Plumbing.EVENT_TYPE))).name("views")
            .flatMap(new Campaign(new java.util.HashMap<>(args), null)).name("campaign"));
    }

    public static DataStream<RowData> buildWith(DataStream<RowData> events, Map<String, String> map) {
        return count(events.filter(e -> VIEW.equals(e.getString(Plumbing.EVENT_TYPE))).name("views")
            .flatMap(new Campaign(null, new java.util.HashMap<>(map))).name("campaign"));
    }

    static DataStream<RowData> count(DataStream<Tuple2<String, Long>> views) {
        return views
            .keyBy(t -> t.f0)
            .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
            .aggregate(new Count(), new Emit()).name("count")
            .returns(InternalTypeInfo.of(Y1Job.OUT));
    }

    static final class Campaign extends RichFlatMapFunction<RowData, Tuple2<String, Long>> {
        private final java.util.HashMap<String, String> args, fixed;
        private transient Map<String, String> map;

        Campaign(java.util.HashMap<String, String> args, java.util.HashMap<String, String> fixed) {
            this.args = args;
            this.fixed = fixed;
        }

        @Override
        public void open(OpenContext ctx) {
            map = fixed != null ? fixed : Plumbing.campaigns(args);
        }

        @Override
        public void flatMap(RowData e, Collector<Tuple2<String, Long>> out) {
            String c = map.get(e.getString(Plumbing.AD_ID).toString());
            if (c != null) {
                out.collect(Tuple2.of(c, 1L));
            }
        }
    }

    static final class Count implements AggregateFunction<Tuple2<String, Long>, Long, Long> {
        public Long createAccumulator() { return 0L; }
        public Long add(Tuple2<String, Long> v, Long a) { return a + 1; }
        public Long getResult(Long a) { return a; }
        public Long merge(Long a, Long b) { return a + b; }
    }

    static final class Emit extends ProcessWindowFunction<Long, RowData, String, TimeWindow> {
        @Override
        public void process(String campaign, Context ctx, Iterable<Long> counts, Collector<RowData> out) {
            long n = counts.iterator().next();
            out.collect(GenericRowData.of(StringData.fromString(campaign), TimestampData.fromEpochMillis(ctx.window().getEnd()), n));
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        Plumbing.sink(build(Plumbing.events(env, a), a), Y1Job.OUT, Y1Job.KEY, a);
        env.execute(a.get("job-name"));
    }
}
