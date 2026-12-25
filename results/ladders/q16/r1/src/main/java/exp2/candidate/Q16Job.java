// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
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

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Map;

/**
 * Nexmark q16 (channel statistics per day), see q16.sql. The plumbing (source, decoding, sink) is
 * fixed in {@link Plumbing}; everything between {@code events} and {@code sink} is yours to
 * change.
 *
 * <p>This starting version mirrors the stock plan with Flink-managed keyed state:
 * <ol>
 *   <li>{@link Distinct}, keyed by (channel, day, kind, id mod 1024): per distinct bidder (kind 0)
 *       or auction (kind 1) id, the bit mask of price ranks seen; emits count deltas for ids or
 *       ranks seen for the first time, plus plain bid counts and the latest minute from kind 0.
 *   <li>{@link PerGroup}, keyed by (channel, day): adds up the deltas, tracks max(minute), and emits
 *       an upsert of the q16 row about once per second while it changes, and at end of input.
 * </ol>
 *
 * <p>Output: upsert stream keyed by (channel, day), columns as in q16.sql.
 */
public final class Q16Job {
    static final String[] COUNTS = {"total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "total_bidders",
        "rank1_bidders", "rank2_bidders", "rank3_bidders", "total_auctions", "rank1_auctions", "rank2_auctions",
        "rank3_auctions"};
    static final RowType OUT;

    static {
        String[] names = new String[15];
        LogicalType[] types = new LogicalType[15];
        names[0] = "channel"; names[1] = "day"; names[2] = "minute";
        types[0] = Plumbing.varchar(); types[1] = Plumbing.varchar(); types[2] = Plumbing.varchar();
        for (int i = 0; i < 12; i++) {
            names[3 + i] = COUNTS[i];
            types[3 + i] = new BigIntType();
        }
        OUT = Plumbing.row(names, types);
    }

    /** (group "channel|day", kind, id, rank<<16 | minute-of-day) */
    static final TypeInformation<Tuple4<String, Integer, Long, Integer>> ENTRY =
        Types.TUPLE(Types.STRING, Types.INT, Types.LONG, Types.INT);
    /** (group, kind, deltas[12] laid out like COUNTS, minute-of-day or -1) */
    static final TypeInformation<Tuple4<String, Integer, long[], Integer>> DELTA =
        TypeInformation.of(new TypeHint<Tuple4<String, Integer, long[], Integer>>() {});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();   // ablation: the object-reuse step

        DataStream<Tuple4<String, Integer, Long, Integer>> entries = Plumbing.events(env, a)
            .filter(e -> e.getInt(Plumbing.EVENT_TYPE) == Plumbing.BID)
            .flatMap((RowData e, Collector<Tuple4<String, Integer, Long, Integer>> out) -> {
                RowData b = e.getRow(Plumbing.BID_ROW, 7);
                LocalDateTime t = LocalDateTime.ofEpochSecond(
                    Math.floorDiv(Rows.millis(b, Plumbing.B_DATE_TIME), 1000L), 0, ZoneOffset.UTC);
                String group = b.getString(Plumbing.B_CHANNEL).toString() + "|" + t.toLocalDate();
                long p = b.getLong(Plumbing.B_PRICE);
                int rank = p < 10_000 ? 1 : p < 1_000_000 ? 2 : 3;
                int tag = (rank << 16) | (t.getHour() * 60 + t.getMinute());
                out.collect(Tuple4.of(group, 0, b.getLong(Plumbing.B_BIDDER), tag));
                out.collect(Tuple4.of(group, 1, b.getLong(Plumbing.B_AUCTION), tag));
            })
            .returns(ENTRY)
            .name("explode");

        DataStream<Tuple4<String, Integer, long[], Integer>> deltas = entries
            .keyBy(t -> t.f0 + "|" + t.f1 + "|" + Math.floorMod(t.f2, 1024))
            .process(new Distinct())
            .returns(DELTA)
            .name("distinct");

        DataStream<RowData> rows = deltas
            .keyBy(t -> t.f0)
            .process(new PerGroup())
            .returns(InternalTypeInfo.of(OUT))
            .name("per-group");

        Plumbing.sink(rows, OUT, new String[] {"channel", "day"}, a);
        env.execute(a.get("job-name"));
    }

    static final class Distinct extends KeyedProcessFunction<String, Tuple4<String, Integer, Long, Integer>,
        Tuple4<String, Integer, long[], Integer>> {
        private transient MapState<Long, Integer> masks;
        private transient ValueState<long[]> pending;
        private transient ValueState<Tuple2<String, Integer>> keyInfo;
        private transient ValueState<Integer> pendingMinute;

        @Override
        public void open(OpenContext ctx) {
            masks = getRuntimeContext().getMapState(new MapStateDescriptor<>("masks", Types.LONG, Types.INT));
            pending = getRuntimeContext().getState(new ValueStateDescriptor<>("pending", TypeInformation.of(long[].class)));
            keyInfo = getRuntimeContext().getState(new ValueStateDescriptor<>("keyInfo", Types.TUPLE(Types.STRING, Types.INT)));
            pendingMinute = getRuntimeContext().getState(new ValueStateDescriptor<>("minute", Types.INT));
        }

        @Override
        public void processElement(Tuple4<String, Integer, Long, Integer> t, Context ctx,
                                   Collector<Tuple4<String, Integer, long[], Integer>> out) throws Exception {
            long[] p = pending.value();
            if (p == null) {
                p = new long[12];
            }
            int rank = t.f3 >>> 16, minute = t.f3 & 0xffff;
            if (t.f1 == 0) {
                p[0]++;
                p[rank]++;
                Integer m = pendingMinute.value();
                if (m == null || minute > m) {
                    pendingMinute.update(minute);
                }
            }
            int add = 1 | (1 << rank);
            Integer old = masks.get(t.f2);
            int was = old == null ? 0 : old;
            int fresh = add & ~was;
            if (fresh != 0) {
                masks.put(t.f2, was | add);
                int base = t.f1 == 0 ? 4 : 8;
                for (int bit = 0; bit < 4; bit++) {
                    if ((fresh & (1 << bit)) != 0) {
                        p[base + bit]++;
                    }
                }
            }
            pending.update(p);
            if (keyInfo.value() == null) {
                keyInfo.update(Tuple2.of(t.f0, t.f1));
                ctx.timerService().registerEventTimeTimer(Long.MAX_VALUE);
            }
            long now = ctx.timerService().currentProcessingTime();
            ctx.timerService().registerProcessingTimeTimer((now / 1000 + 1) * 1000);
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<Tuple4<String, Integer, long[], Integer>> out)
            throws Exception {
            long[] p = pending.value();
            if (p != null) {
                Tuple2<String, Integer> k = keyInfo.value();
                Integer m = pendingMinute.value();
                out.collect(Tuple4.of(k.f0, k.f1, p, m == null ? -1 : m));
                pending.clear();
                pendingMinute.clear();
            }
        }
    }

    static final class PerGroup extends KeyedProcessFunction<String, Tuple4<String, Integer, long[], Integer>, RowData> {
        private transient ValueState<long[]> totals;
        private transient ValueState<Integer> maxMinute;
        private transient ValueState<Boolean> dirty;

        @Override
        public void open(OpenContext ctx) {
            totals = getRuntimeContext().getState(new ValueStateDescriptor<>("totals", TypeInformation.of(long[].class)));
            maxMinute = getRuntimeContext().getState(new ValueStateDescriptor<>("maxMinute", Types.INT));
            dirty = getRuntimeContext().getState(new ValueStateDescriptor<>("dirty", Types.BOOLEAN));
        }

        @Override
        public void processElement(Tuple4<String, Integer, long[], Integer> d, Context ctx, Collector<RowData> out)
            throws Exception {
            long[] v = totals.value();
            if (v == null) {
                v = new long[12];
                ctx.timerService().registerEventTimeTimer(Long.MAX_VALUE);
            }
            for (int i = 0; i < 12; i++) {
                v[i] += d.f2[i];
            }
            totals.update(v);
            if (d.f3 >= 0) {
                Integer m = maxMinute.value();
                if (m == null || d.f3 > m) {
                    maxMinute.update(d.f3);
                }
            }
            dirty.update(true);
            long now = ctx.timerService().currentProcessingTime();
            ctx.timerService().registerProcessingTimeTimer((now / 1000 + 1) * 1000);
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> out) throws Exception {
            if (!Boolean.TRUE.equals(dirty.value()) || maxMinute.value() == null) {
                return;
            }
            long[] v = totals.value();
            String[] g = ctx.getCurrentKey().split("\\|", 2);
            int m = maxMinute.value();
            Object[] f = new Object[15];
            f[0] = StringData.fromString(g[0]);
            f[1] = StringData.fromString(g[1]);
            f[2] = StringData.fromString(String.format("%02d:%02d", m / 60, m % 60));
            for (int i = 0; i < 12; i++) {
                f[3 + i] = v[i];
            }
            out.collect(GenericRowData.of(f));
            dirty.update(false);
        }
    }
}
