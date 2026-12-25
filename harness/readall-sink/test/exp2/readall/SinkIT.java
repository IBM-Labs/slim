package exp2.readall;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import java.io.File;
import java.nio.file.Files;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class SinkIT {
    static final int N = 60_000, K = 50;
    static final AtomicBoolean THROWN = new AtomicBoolean();
    static final AtomicLong CHECKPOINTS = new AtomicLong();
    static int fails;

    static void expect(boolean c, String what) {
        System.out.println((c ? "  ok   " : "  FAIL ") + what);
        if (!c) {
            fails++;
        }
    }

    static final class Fail extends RichMapFunction<Long, Long> implements CheckpointListener {
        @Override
        public Long map(Long x) throws Exception {
            if (x % 100 == 0) {
                Thread.sleep(2);
            }

            if (x >= N / 2 && CHECKPOINTS.get() >= 2 && getRuntimeContext().getTaskInfo().getAttemptNumber() == 0
                    && THROWN.compareAndSet(false, true)) {
                throw new RuntimeException("SinkIT: injected failure");
            }
            return x;
        }

        @Override
        public void notifyCheckpointComplete(long id) {
            CHECKPOINTS.incrementAndGet();
        }
    }

    static final RowType ROW = RowType.of(new LogicalType[] {new BigIntType(), new VarCharType(VarCharType.MAX_LENGTH), new BigIntType()},
        new String[] {"id", "s", "m"});
    static final RowType Q16 = RowType.of(new LogicalType[] {new VarCharType(VarCharType.MAX_LENGTH), new VarCharType(VarCharType.MAX_LENGTH), new BigIntType()},
        new String[] {"channel", "day", "total_bids"});

    static RowData row(long id) {
        return GenericRowData.of(id, StringData.fromString("s" + (id % 97)), id % 13);
    }

    static RowData q16(long k, long n, RowKind kind) {
        GenericRowData r = GenericRowData.of(StringData.fromString("c" + k), StringData.fromString("d" + (k % 3)), n);
        r.setRowKind(kind);
        return r;
    }

    static final class Count extends KeyedProcessFunction<Long, Long, RowData> {
        final boolean changelog;
        transient ValueState<Long> n;

        Count(boolean changelog) {
            this.changelog = changelog;
        }

        @Override
        public void open(OpenContext c) {
            n = getRuntimeContext().getState(new ValueStateDescriptor<>("n", Types.LONG));
        }

        @Override
        public void processElement(Long x, Context ctx, Collector<RowData> out) throws Exception {
            Long v = n.value();
            long k = ctx.getCurrentKey();
            if (changelog && v != null) {
                out.collect(q16(k, v, RowKind.UPDATE_BEFORE));
            }
            long w = v == null ? 1 : v + 1;
            n.update(w);
            out.collect(q16(k, w, changelog ? (v == null ? RowKind.INSERT : RowKind.UPDATE_AFTER) : RowKind.INSERT));
        }
    }

    static StreamExecutionEnvironment env() {
        Configuration c = new Configuration();
        c.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        c.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
        c.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(100));
        StreamExecutionEnvironment e = StreamExecutionEnvironment.getExecutionEnvironment(c);
        e.setParallelism(2);
        e.enableCheckpointing(150);
        return e;
    }

    static String combine(String d, String q) throws Exception {
        File o = new File(d, q + ".out.json");
        Checksums.main(new String[] {"combine", d, q, o.getPath()});
        return new String(Files.readAllBytes(o.toPath()));
    }

    static String get(String json, String k) {
        Matcher m = Pattern.compile("\"" + k + "\": (\"([^\"]*)\"|[^,}]+)").matcher(json);
        return m.find() ? (m.group(2) != null ? m.group(2) : m.group(1).trim()) : null;
    }

    static void check(String d, String q, long rows, long hash) throws Exception {
        String j = combine(d, q);
        boolean failover = false;
        File[] fs = new File(d).listFiles((x, n) -> n.startsWith(q + "-") && n.endsWith(".json"));
        for (File f : fs) {
            String s = new String(Files.readAllBytes(f.toPath()));
            failover |= !"0".equals(get(s, "attempt")) && Long.parseLong(get(s, "restored_from")) > 0;
        }
        expect(String.valueOf(rows).equals(get(j, "rows")) && String.format("%016x", hash).equals(get(j, "hash"))
                && j.contains("\"complete\": true") && failover,
            q + " (" + get(j, "mode") + "): " + get(j, "rows") + "/" + get(j, "hash") + " = expected " + rows + "/"
                + String.format("%016x", hash) + "; restored after the injected failure: " + failover + "; " + get(j, "notes"));
    }

    public static void main(String[] a) throws Exception {
        String d = a[0];
        new File(d).mkdirs();
        System.setProperty("readall.checksum.dir", d);
        ReadAll.Reader rr = new ReadAll.Reader(ROW, false), rq = new ReadAll.Reader(Q16, false);
        long[] cnt = new long[K];
        for (long i = 0; i < N; i++) {
            cnt[(int) (i % K)]++;
        }
        long fin = 0;
        for (int k = 0; k < K; k++) {
            fin += rq.read(q16(k, cnt[k], RowKind.INSERT));
        }

        System.out.println("1. append (agent job), failure and restore");
        THROWN.set(false);
        CHECKPOINTS.set(0);
        StreamExecutionEnvironment e = env();
        e.fromSequence(0, N - 1).map(new Fail()).map(SinkIT::row).returns(InternalTypeInfo.of(ROW))
            .sinkTo(new ReadAll.RowSink(ROW)).name("readall");
        e.execute("qa");
        long h = 0;
        for (long i = 0; i < N; i++) {
            h += rr.read(row(i));
        }
        check(d, "qa", N, h);

        System.out.println("2. changelog (-U/+U as stock SQL emits), failure and restore");
        THROWN.set(false);
        CHECKPOINTS.set(0);
        e = env();
        e.fromSequence(0, N - 1).map(new Fail()).keyBy(x -> x % K).process(new Count(true)).returns(InternalTypeInfo.of(Q16))
            .sinkTo(new ReadAll.RowSink(Q16, true)).name("readall");
        e.execute("qc");
        check(d, "qc", K, fin);

        System.out.println("3. upsert (an agent job of q16: keyed counts, the last row per key), failure and restore");
        THROWN.set(false);
        CHECKPOINTS.set(0);
        e = env();
        e.fromSequence(0, N - 1).map(new Fail()).keyBy(x -> x % K).process(new Count(false)).returns(InternalTypeInfo.of(Q16))
            .sinkTo(new ReadAll.RowSink(Q16)).name("readall");
        e.execute("q16");
        check(d, "q16", K, fin);

        System.out.println("4. stock SQL through the 'readall' connector (changelog of a GROUP BY)");
        TableEnvironment t = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        t.getConfig().set("pipeline.name", "qsql");
        t.getConfig().set("parallelism.default", "2");
        t.executeSql("CREATE TABLE src (id BIGINT) WITH ('connector' = 'datagen', 'fields.id.kind' = 'sequence', "
            + "'fields.id.start' = '0', 'fields.id.end' = '" + (N - 1) + "')");
        t.executeSql("CREATE TABLE snk (channel STRING, `day` STRING, total_bids BIGINT) WITH ('connector' = 'readall')");
        t.executeSql("INSERT INTO snk SELECT CONCAT('c', CAST(MOD(id, " + K + ") AS STRING)), CONCAT('d', CAST(MOD(MOD(id, " + K
            + "), 3) AS STRING)), COUNT(*) FROM src GROUP BY MOD(id, " + K + ")").await();
        String j = combine(d, "qsql");
        expect(String.valueOf(K).equals(get(j, "rows")) && String.format("%016x", fin).equals(get(j, "hash")) && j.contains("\"complete\": true")
                && "changelog".equals(get(j, "mode")),
            "qsql (" + get(j, "mode") + ", observed " + get(j, "observed") + " rows): " + get(j, "rows") + "/" + get(j, "hash")
                + " = the final table " + K + "/" + String.format("%016x", fin));
        System.out.println("SINK-IT " + (fails == 0 ? "PASS" : "FAIL (" + fails + ")"));
        System.exit(fails == 0 ? 0 : 1);
    }
}
