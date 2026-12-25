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
 * JSON format with the taxi trace's schema (harness/trace/sql/ddl_kafka.sql), exactly-once Kafka sink with
 * Flink's JSON format.
 * Throughput differences therefore come from what happens between {@link #events} and
 * {@link #sink}.
 */
public final class Plumbing {
    /** Maximum parallelism, i.e. the number of key groups. Fixed so that rescaling keeps key groups. */
    public static final int MAX_PARALLELISM = 128;

    /** Event types (field EVENT_TYPE of an event row). */
    public static final int PICKUP = 0, DROPOFF = 1;

    /** Field positions in an event row returned by {@link #events}. */
    public static final int EVENT_TYPE = 0, PICKUP_ROW = 1, DROPOFF_ROW = 2;

    /** Field positions in the pickup row (getRow(PICKUP_ROW, 4)). */
    public static final int P_TRIP = 0, P_PU_ZONE = 1, P_PASSENGERS = 2, P_DATE_TIME = 3;

    /** Field positions in the dropoff row (getRow(DROPOFF_ROW, 6)). Money in cents, distance in 1/100 mile. */
    public static final int D_TRIP = 0, D_DO_ZONE = 1, D_DISTANCE = 2, D_FARE = 3, D_TOTAL = 4, D_DATE_TIME = 5;

    public static final RowType PICKUP_TYPE = row(
        new String[] {"trip", "pu_zone", "passengers", "dateTime"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3)});
    public static final RowType DROPOFF_TYPE = row(
        new String[] {"trip", "do_zone", "distance", "fare", "total", "dateTime"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType(),
            new TimestampType(3)});
    public static final RowType EVENT_TYPE_ROW = row(new String[] {"event_type", "pickup", "dropoff"},
        new LogicalType[] {new IntType(), PICKUP_TYPE, DROPOFF_TYPE});

    private Plumbing() {}

    /**
     * Parsed program arguments: --job-name, --sink kafka|blackhole, --output-topic (for kafka),
     * --source kafka, and --input-topic.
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
     * All events of the taxi trace (pickups and dropoffs). Each element is a row with EVENT_TYPE (int) and exactly
     * one non-null nested row: PICKUP_ROW or DROPOFF_ROW. Timestamps are TimestampData with millisecond precision
     * and no time zone. The stream carries Flink's watermark exactly as the stock SQL job declares it (WATERMARK
     * FOR dateTime AS dateTime - 4 s, harness/trace/sql/ddl_kafka.sql): per source split (Kafka partition), the
     * largest event time seen minus {@link #WATERMARK_DELAY_MS}; at an operator, the minimum over its inputs. Use it
     * (event-time timers, {@code ctx.timerService().currentWatermark()}); do not generate watermarks yourself.
     * Flink emits a final watermark when the bounded input ends.
     *
     * <p>The source is a Kafka topic read from the earliest to the latest offset at start-up, decoded with Flink's
     * JSON format, for the correctness gate (--input-topic, the gate topic) and the benchmark (the replay topic).
     */
    public static DataStream<RowData> events(StreamExecutionEnvironment env, Map<String, String> a) {
        KafkaSource<RowData> source = KafkaSource.<RowData>builder()
            .setBootstrapServers("localhost:9092")
            .setTopics(a.get("input-topic"))
            .setGroupId(a.get("job-name"))
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setBounded(a.containsKey("stop-offsets") ? stopAt(a) : OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new JsonParserRowDataDeserializationSchema(
                EVENT_TYPE_ROW, InternalTypeInfo.of(EVENT_TYPE_ROW), false, false, TimestampFormat.SQL))
            .build();
        return env.fromSource(source, watermarks(), "kafka").name("events");
    }

    /** Watermark delay of the stock SQL job's source (WATERMARK FOR dateTime AS dateTime - INTERVAL '4' SECOND). */
    public static final long WATERMARK_DELAY_MS = 4000;

    /** Event time of an event row (milliseconds): the pickup's or the dropoff's dateTime. */
    public static long eventTime(RowData r) {
        if (r.getInt(EVENT_TYPE) == PICKUP) {
            return r.getRow(PICKUP_ROW, 4).getTimestamp(P_DATE_TIME, 3).getMillisecond();
        }
        return r.getRow(DROPOFF_ROW, 6).getTimestamp(D_DATE_TIME, 3).getMillisecond();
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

    /** --stop-offsets P:O,P:O,... (harness only: an input that is still being written when the job starts). */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static OffsetsInitializer stopAt(Map<String, String> a) {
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
