// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.util.HashMap;
import java.util.Map;

/**
 * Trace t2 (see t2.sql): the 10 busiest pickup zones per 1-hour tumbling window of pickup time.
 *
 * <p>Stage-4 layout: a pre-aggregation chained to the source (pickups only, projected to (window_start, pu_zone),
 * counted in a heap table and flushed before any watermark that can fire a held window and before every checkpoint
 * barrier, so it holds no checkpointed
 * state); count keyed by (window_start, pu_zone) in a managed ValueState with one event-time timer at window_end-1;
 * top10 keyed by window_start with a managed ValueState of at most 10 packed (zone, num) pairs. Late partials (window
 * already fired at the count operator) are dropped as Flink's windows drop late records.
 */
public final class T2Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"window_start", "window_end", "pu_zone", "num"},
        new LogicalType[] {new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType()});

    /** Output key (the skeleton's KEY): none, the output is append-only. A method, not a static array field. */
    static String[] key() {
        return new String[0];
    }

    static final long HOUR = 3_600_000L;
    /** pu_zone NULL (sorts first in ASC). */
    static final long NULL_ZONE = Long.MIN_VALUE;

    static final TypeInformation<Tuple3<Long, Long, Long>> PARTIAL = Types.TUPLE(Types.LONG, Types.LONG, Types.LONG);

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<Tuple3<Long, Long, Long>> partials = events
            .transform("preagg", PARTIAL, new PreAgg()).name("preagg");

        DataStream<Tuple3<Long, Long, Long>> counts = partials
            .keyBy(new KeySelector<Tuple3<Long, Long, Long>, Tuple2<Long, Long>>() {
                public Tuple2<Long, Long> getKey(Tuple3<Long, Long, Long> t) {
                    return Tuple2.of(t.f0, t.f1);
                }
            }, Types.TUPLE(Types.LONG, Types.LONG))
            .process(new Count()).returns(PARTIAL).name("count");

        DataStream<RowData> rows = counts
            .keyBy(new KeySelector<Tuple3<Long, Long, Long>, Long>() {
                public Long getKey(Tuple3<Long, Long, Long> t) {
                    return t.f0;
                }
            }, Types.LONG)
            .process(new Top10()).returns(InternalTypeInfo.of(OUT)).name("top10");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /**
     * Pre-filter and pre-aggregation before the shuffle: drops dropoffs, counts pickups per (window_start, zone).
     * Dense arrays for the two most recent windows (zones 0..1023), a hash map fallback for anything else. Flushed
     * before forwarding each watermark, before each barrier, at end of input and when the fallback grows large.
     */
    static final class PreAgg extends AbstractStreamOperator<Tuple3<Long, Long, Long>>
            implements OneInputStreamOperator<RowData, Tuple3<Long, Long, Long>>,
            org.apache.flink.streaming.api.operators.BoundedOneInput {
        static final int Z = 1024;
        private transient long ws0, ws1;
        private transient long[] c0, c1;
        private transient boolean any0, any1;
        /** Smallest window_end - 1 among the held partials: a watermark below it cannot fire any of them. */
        private transient long minFire;
        private transient HashMap<Tuple2<Long, Long>, long[]> other;
        private transient Tuple3<Long, Long, Long> out;
        private transient StreamRecord<Tuple3<Long, Long, Long>> rec;

        @Override
        public void open() throws Exception {
            super.open();
            c0 = new long[Z];
            c1 = new long[Z];
            ws0 = ws1 = Long.MIN_VALUE;
            minFire = Long.MAX_VALUE;
            other = new HashMap<>();
            out = new Tuple3<>();
            rec = new StreamRecord<>(out);
        }

        @Override
        public void processElement(StreamRecord<RowData> r) {
            RowData e = r.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.PICKUP) {
                return;
            }
            RowData p = e.getRow(Plumbing.PICKUP_ROW, 4);
            long t = p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond();
            long ws = Math.floorDiv(t, HOUR) * HOUR;
            long zone = p.isNullAt(Plumbing.P_PU_ZONE) ? NULL_ZONE : p.getLong(Plumbing.P_PU_ZONE);
            if (ws + (HOUR - 1) < minFire) {
                minFire = ws + (HOUR - 1);
            }
            if (zone >= 0 && zone < Z) {
                int z = (int) zone;
                if (ws == ws0) {
                    c0[z]++;
                    any0 = true;
                    return;
                }
                if (ws == ws1) {
                    c1[z]++;
                    any1 = true;
                    return;
                }
                if (!any1) {
                    ws1 = ws;
                    c1[z]++;
                    any1 = true;
                    return;
                }
                if (!any0) {
                    ws0 = ws;
                    c0[z]++;
                    any0 = true;
                    return;
                }
            }
            other.computeIfAbsent(Tuple2.of(ws, zone), k -> new long[1])[0]++;
            if (other.size() > 4096) {
                flush();
            }
        }

        private void emit(long ws, long zone, long n) {
            out.f0 = ws;
            out.f1 = zone;
            out.f2 = n;
            rec.replace(out, ws);
            output.collect(rec);
        }

        private void flush() {
            minFire = Long.MAX_VALUE;
            if (any0) {
                for (int z = 0; z < Z; z++) {
                    if (c0[z] != 0) {
                        emit(ws0, z, c0[z]);
                        c0[z] = 0;
                    }
                }
                any0 = false;
            }
            if (any1) {
                for (int z = 0; z < Z; z++) {
                    if (c1[z] != 0) {
                        emit(ws1, z, c1[z]);
                        c1[z] = 0;
                    }
                }
                any1 = false;
            }
            if (!other.isEmpty()) {
                for (Map.Entry<Tuple2<Long, Long>, long[]> en : other.entrySet()) {
                    emit(en.getKey().f0, en.getKey().f1, en.getValue()[0]);
                }
                other.clear();
            }
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            // A partial held across a watermark below its window's fire time is not late downstream either
            // (the downstream watermark is at most this one); flush before any watermark that can fire it.
            if (mark.getTimestamp() >= minFire) {
                flush();
            }
            super.processWatermark(mark);
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            super.prepareSnapshotPreBarrier(checkpointId);
            flush();
        }

        @Override
        public void endInput() {
            flush();
        }

        @Override
        public void finish() throws Exception {
            flush();
            super.finish();
        }
    }

    /** COUNT(*) per (window_start, pu_zone); fires at window_end - 1 like Flink's tumbling window. */
    static final class Count
            extends KeyedProcessFunction<Tuple2<Long, Long>, Tuple3<Long, Long, Long>, Tuple3<Long, Long, Long>> {
        private transient ValueState<Long> n;
        private transient Tuple3<Long, Long, Long> out;

        @Override
        public void open(OpenContext ctx) {
            n = getRuntimeContext().getState(new ValueStateDescriptor<>("n", Types.LONG));
            out = new Tuple3<>();
        }

        @Override
        public void processElement(Tuple3<Long, Long, Long> t, Context ctx, Collector<Tuple3<Long, Long, Long>> o)
                throws Exception {
            long fire = t.f0 + HOUR - 1;
            if (fire <= ctx.timerService().currentWatermark()) {
                return; // late: the window has fired (Flink drops it)
            }
            Long v = n.value();
            if (v == null) {
                ctx.timerService().registerEventTimeTimer(fire);
                n.update(t.f2);
            } else {
                n.update(v + t.f2);
            }
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<Tuple3<Long, Long, Long>> o) throws Exception {
            Long v = n.value();
            if (v != null) {
                Tuple2<Long, Long> k = ctx.getCurrentKey();
                out.f0 = k.f0;
                out.f1 = k.f1;
                out.f2 = v;
                o.collect(out);
                n.clear();
            }
        }
    }

    /** Top 10 of a window's (zone, num) rows by num DESC, zone ASC (NULL first); fires at window_end - 1. */
    static final class Top10 extends KeyedProcessFunction<Long, Tuple3<Long, Long, Long>, RowData> {
        /** [zone0, num0, zone1, num1, ...], sorted, at most 10 pairs. */
        private transient ValueState<long[]> top;

        @Override
        public void open(OpenContext ctx) {
            top = getRuntimeContext().getState(
                new ValueStateDescriptor<>("top", org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO));
        }

        static boolean before(long za, long na, long zb, long nb) {
            return na != nb ? na > nb : za < zb;
        }

        @Override
        public void processElement(Tuple3<Long, Long, Long> t, Context ctx, Collector<RowData> o) throws Exception {
            long ws = t.f0;
            long zone = t.f1;
            long num = t.f2;
            long[] a = top.value();
            if (a == null) {
                ctx.timerService().registerEventTimeTimer(ws + HOUR - 1);
                top.update(new long[] {zone, num});
                return;
            }
            int k = a.length / 2;
            int pos = k;
            while (pos > 0 && before(zone, num, a[2 * (pos - 1)], a[2 * (pos - 1) + 1])) {
                pos--;
            }
            if (pos >= 10) {
                return;
            }
            int nk = Math.min(10, k + 1);
            long[] b = new long[2 * nk];
            System.arraycopy(a, 0, b, 0, 2 * pos);
            b[2 * pos] = zone;
            b[2 * pos + 1] = num;
            System.arraycopy(a, 2 * pos, b, 2 * pos + 2, 2 * (nk - pos - 1));
            top.update(b);
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<RowData> o) throws Exception {
            long[] a = top.value();
            if (a == null) {
                return;
            }
            long ws = ctx.getCurrentKey();
            TimestampData s = TimestampData.fromEpochMillis(ws);
            TimestampData e = TimestampData.fromEpochMillis(ws + HOUR);
            for (int i = 0; i < a.length; i += 2) {
                o.collect(GenericRowData.of(s, e, a[i] == NULL_ZONE ? null : a[i], a[i + 1]));
            }
            top.clear();
        }
    }
}
