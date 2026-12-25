package exp2.candidate;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchemaBuilder;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.common.TimestampFormat;
import org.apache.flink.formats.json.JsonFormatOptions;
import org.apache.flink.formats.json.JsonParserRowDataDeserializationSchema;
import org.apache.flink.formats.json.JsonRowDataSerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;

import java.util.HashMap;
import java.util.Map;

/**
 * FIXED PLUMBING. Do not modify this file.
 *
 * <p>Source, decoding and sink are the same as in the stock Flink SQL job: Kafka source, Flink's
 * JSON format with the Nexmark Kafka schema, exactly-once Kafka sink with Flink's JSON format.
 * Throughput differences therefore come from what happens between {@link #events} and
 * {@link #sink}.
 */
public final class Plumbing {
    /** Maximum parallelism, i.e. the number of key groups. Fixed so that rescaling keeps key groups. */
    public static final int MAX_PARALLELISM = 128;

    /** Event types (field EVENT_TYPE of an event row). */
    public static final int PERSON = 0, AUCTION = 1, BID = 2;

    /** Field positions in an event row returned by {@link #events}. */
    public static final int EVENT_TYPE = 0, PERSON_ROW = 1, AUCTION_ROW = 2, BID_ROW = 3;

    /** Field positions in the person row (getRow(PERSON_ROW, 8)). */
    public static final int P_ID = 0, P_NAME = 1, P_EMAIL = 2, P_CREDIT_CARD = 3, P_CITY = 4, P_STATE = 5,
        P_DATE_TIME = 6, P_EXTRA = 7;

    /** Field positions in the auction row (getRow(AUCTION_ROW, 10)). */
    public static final int A_ID = 0, A_ITEM_NAME = 1, A_DESCRIPTION = 2, A_INITIAL_BID = 3, A_RESERVE = 4,
        A_DATE_TIME = 5, A_EXPIRES = 6, A_SELLER = 7, A_CATEGORY = 8, A_EXTRA = 9;

    /** Field positions in the bid row (getRow(BID_ROW, 7)). */
    public static final int B_AUCTION = 0, B_BIDDER = 1, B_PRICE = 2, B_CHANNEL = 3, B_URL = 4, B_DATE_TIME = 5,
        B_EXTRA = 6;

    public static final RowType PERSON_TYPE = row(
        new String[] {"id", "name", "emailAddress", "creditCard", "city", "state", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), varchar(), varchar(), varchar(), varchar(), varchar(),
            new TimestampType(3), varchar()});
    public static final RowType AUCTION_TYPE = row(
        new String[] {"id", "itemName", "description", "initialBid", "reserve", "dateTime", "expires", "seller",
            "category", "extra"},
        new LogicalType[] {new BigIntType(), varchar(), varchar(), new BigIntType(), new BigIntType(),
            new TimestampType(3), new TimestampType(3), new BigIntType(), new BigIntType(), varchar()});
    public static final RowType BID_TYPE = row(
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), varchar(), varchar(),
            new TimestampType(3), varchar()});
    public static final RowType EVENT_TYPE_ROW = row(new String[] {"event_type", "person", "auction", "bid"},
        new LogicalType[] {new IntType(), PERSON_TYPE, AUCTION_TYPE, BID_TYPE});

    private Plumbing() {}

    /**
     * Parsed program arguments: --job-name, --sink kafka|blackhole, --output-topic (for kafka),
     * --source kafka|nexmark, and --input-topic (kafka) or --events (nexmark). Harness only:
     * --state-full-base true (OwnedState's full bases in the V2 warm-up job, see {@link #events}).
     */
    public static Map<String, String> args(String[] args) {
        Map<String, String> a = new HashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            a.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        }
        a.putIfAbsent("sink", "kafka");
        a.putIfAbsent("source", "kafka");
        a.putIfAbsent("output-topic", "");
        if (!a.containsKey("job-name")) {
            throw new IllegalArgumentException("missing --job-name");
        }
        return a;
    }

    public static StreamExecutionEnvironment env() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setMaxParallelism(MAX_PARALLELISM);
        return env;
    }

    /**
     * All Nexmark events (persons, auctions and bids). Each element is a row with EVENT_TYPE
     * (int) and exactly one non-null nested row: PERSON_ROW, AUCTION_ROW or BID_ROW. Timestamps
     * are TimestampData with millisecond precision and no time zone. The stream carries Flink's
     * watermark exactly as the stock SQL job declares it (WATERMARK FOR dateTime AS dateTime - 4 s):
     * per source split (Kafka partition or generator split), the largest event time seen minus
     * {@link #WATERMARK_DELAY_MS}; at an operator, the minimum over its inputs. Use it (event-time
     * timers, {@code ctx.timerService().currentWatermark()}); do not generate watermarks yourself.
     * Flink emits a final watermark when the bounded input ends.
     *
     * <p>Two sources, chosen by the harness: {@code --source kafka} reads a topic from the
     * earliest to the latest offset at start-up, decoding Nexmark's JSON with Flink's JSON format
     * (correctness gate); {@code --source nexmark} runs Nexmark's own data generator inside Flink
     * (benchmark, as in the Nexmark suite). Both produce the same row layout. Never rely on
     * which one is used.
     */
    public static DataStream<RowData> events(StreamExecutionEnvironment env, Map<String, String> a) {
        // the benchmark's state measurement (harness/nexmark-cluster/vm_run.sh, STATE_FULL_BASE=1): in the warm-up job
        // of the V2 procedure (the job with --keep-alive true, whose last checkpoint is the state at the end of the
        // warm-up), OwnedState writes full bases at every checkpoint, so that its managed state is the live state
        if (Boolean.parseBoolean(a.get("state-full-base")) && Boolean.parseBoolean(a.get("keep-alive"))) {
            Map<String, String> p = new HashMap<>(env.getConfig().getGlobalJobParameters().toMap());
            p.put("exp2.ownedstate.full-base", "true");
            env.getConfig().setGlobalJobParameters(org.apache.flink.configuration.Configuration.fromMap(p));
        }
        if (a.get("source").equals("nexmark") && a.containsKey("stop-at")) {
            // Nexmark V2 runner (JarQueryRunnerV2): the generator exactly as stock SQL's V2 DDL
            // configures it (current-time base, stop-at for the warm-up, keep-alive), so both arms
            // read the same stream under the same procedure.
            return env.fromSource(com.github.nexmark.flink.source.BenchNexmarkSource.create(
                    Long.parseLong(a.get("events")), Long.parseLong(a.get("stop-at")),
                    Boolean.parseBoolean(a.get("keep-alive")), 100_000, env.getParallelism(),
                    InternalTypeInfo.of(EVENT_TYPE_ROW)),
                watermarks(), "nexmark").name("events");
        }
        if (a.get("source").equals("nexmark")) {
            throw new IllegalArgumentException("--source nexmark needs --stop-at (Nexmark V2 runner)");
        }
        KafkaSource<RowData> source = KafkaSource.<RowData>builder()
            .setBootstrapServers("localhost:9092")
            .setTopics(a.get("input-topic"))
            .setGroupId(a.get("job-name"))
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setBounded(a.containsKey("stop-offsets") ? StopOffsets.of(a) : OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new JsonParserRowDataDeserializationSchema(
                EVENT_TYPE_ROW, InternalTypeInfo.of(EVENT_TYPE_ROW), false, false, TimestampFormat.SQL))
            .build();
        return env.fromSource(source, watermarks(), "kafka").name("events");
    }

    /** Watermark delay of the stock SQL job's source (WATERMARK FOR dateTime AS dateTime - INTERVAL '4' SECOND). */
    public static final long WATERMARK_DELAY_MS = 4000;

    /** Event time of an event row (milliseconds). */
    public static long eventTime(RowData r) {
        int t = r.getInt(EVENT_TYPE);
        if (t == PERSON) {
            return r.getRow(PERSON_ROW, 8).getTimestamp(P_DATE_TIME, 3).getMillisecond();
        }
        if (t == AUCTION) {
            return r.getRow(AUCTION_ROW, 10).getTimestamp(A_DATE_TIME, 3).getMillisecond();
        }
        return r.getRow(BID_ROW, 7).getTimestamp(B_DATE_TIME, 3).getMillisecond();
    }

    /** The stock SQL job's watermark, generated per split: largest event time seen minus the delay. */
    static WatermarkStrategy<RowData> watermarks() {
        return WatermarkStrategy.<RowData>forGenerator(ctx -> new SqlWatermark())
            .withTimestampAssigner((row, ts) -> eventTime(row));
    }

    static final class SqlWatermark implements WatermarkGenerator<RowData> {
        private long max = Long.MIN_VALUE;

        @Override
        public void onEvent(RowData row, long ts, WatermarkOutput out) {
            max = Math.max(max, ts);
        }

        @Override
        public void onPeriodicEmit(WatermarkOutput out) {
            if (max != Long.MIN_VALUE) {
                out.emitWatermark(new Watermark(max - WATERMARK_DELAY_MS));
            }
        }
    }

    /**
     * --stop-offsets (harness only): in its own class, which the JVM loads only when a Kafka source is built, so that
     * Plumbing itself loads on a cluster without the Kafka connector (the Nexmark V2 runner reads the generator).
     */
    static final class StopOffsets {
        /** --stop-offsets P:O,P:O,... (harness only: an input that is still being written when the job starts). */
        @SuppressWarnings({"unchecked", "rawtypes"})
        static OffsetsInitializer of(Map<String, String> a) {
            // Flink's lib/ ships the Kafka connector with Kafka's classes relocated (shaded); build the partition keys
            // with whichever TopicPartition class the connector was compiled against, by reflection.
            try {
                Class<?> tp;
                try {
                    tp = Class.forName("org.apache.flink.kafka.shaded.org.apache.kafka.common.TopicPartition");
                } catch (ClassNotFoundException e) {
                    tp = Class.forName("org.apache.kafka.common.TopicPartition");
                }
                java.lang.reflect.Constructor<?> c = tp.getConstructor(String.class, int.class);
                Map m = new HashMap();
                for (String po : a.get("stop-offsets").split(",")) {
                    String[] x = po.split(":");
                    m.put(c.newInstance(a.get("input-topic"), Integer.parseInt(x[0])), Long.parseLong(x[1]));
                }
                return (OffsetsInitializer) OffsetsInitializer.class.getMethod("offsets", Map.class).invoke(null, m);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException("--stop-offsets", e);
            }
        }
    }

    /**
     * Writes result rows to the output topic with Kafka transactions (exactly-once), or discards
     * them with --sink blackhole. Rows are serialized with Flink's JSON format against
     * {@code rowType}, the same as the stock SQL job's sink. With {@code keyFields} non-empty the
     * record key is a JSON object of those fields (an upsert stream: the last value per key is the
     * result); otherwise records have no key (append-only).
     */
    public static void sink(DataStream<RowData> rows, RowType rowType, String[] keyFields, Map<String, String> a) {
        // Record timestamps are replaced by the emit time: operators may emit rows stamped with
        // event time Long.MAX_VALUE (end-of-input timers), which Kafka rejects.
        DataStream<RowData> stamped = rows
            .assignTimestampsAndWatermarks(WatermarkStrategy.<RowData>noWatermarks()
                .withTimestampAssigner((row, ts) -> System.currentTimeMillis()))
            .name("stamp");
        if (a.get("sink").equals("readall")) {
            // the same sink stock SQL uses under the V2 runner: reads every field, then discards
            stamped.sinkTo(new exp2.readall.ReadAll.RowSink(rowType)).name("readall");
            return;
        }
        if (a.get("sink").equals("blackhole")) {
            stamped.sinkTo(new DiscardingSink<>()).name("blackhole");
            return;
        }
        KafkaRecordSerializationSchemaBuilder<RowData> ser =
            KafkaRecordSerializationSchema.<RowData>builder()
                .setTopic(a.get("output-topic"))
                .setValueSerializationSchema(json(rowType));
        if (keyFields.length > 0) {
            ser.setKeySerializationSchema(new KeyJson(rowType, keyFields));
        }
        String jobName = a.get("job-name");
        KafkaSink<RowData> kafka = KafkaSink.<RowData>builder()
            .setBootstrapServers("localhost:9092")
            .setRecordSerializer(ser.build())
            .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
            .setTransactionalIdPrefix(jobName)
            .setProperty("transaction.timeout.ms", "900000")
            .build();
        stamped.sinkTo(kafka).name("result-sink");
    }

    private static JsonRowDataSerializationSchema json(RowType t) {
        return new JsonRowDataSerializationSchema(t, TimestampFormat.SQL, JsonFormatOptions.MapNullKeyMode.FAIL,
            "null", false, false);
    }

    /** Serializes the key fields of a row as a JSON object. */
    private static final class KeyJson implements SerializationSchema<RowData> {
        private final RowData.FieldGetter[] getters;
        private final JsonRowDataSerializationSchema inner;

        KeyJson(RowType t, String[] keyFields) {
            getters = new RowData.FieldGetter[keyFields.length];
            LogicalType[] types = new LogicalType[keyFields.length];
            for (int i = 0; i < keyFields.length; i++) {
                int idx = t.getFieldIndex(keyFields[i]);
                types[i] = t.getTypeAt(idx);
                getters[i] = RowData.createFieldGetter(types[i], idx);
            }
            inner = json(RowType.of(types, keyFields));
        }

        @Override
        public void open(InitializationContext context) throws Exception {
            inner.open(context);
        }

        @Override
        public byte[] serialize(RowData row) {
            GenericRowData k = new GenericRowData(getters.length);
            for (int i = 0; i < getters.length; i++) {
                k.setField(i, getters[i].getFieldOrNull(row));
            }
            return inner.serialize(k);
        }
    }

    public static RowType row(String[] names, LogicalType[] types) {
        return RowType.of(types, names);
    }

    public static VarCharType varchar() {
        return new VarCharType(VarCharType.MAX_LENGTH);
    }
}
