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
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import java.util.HashMap;
import java.util.Map;

/**
 * FIXED PLUMBING. Do not modify this file.
 *
 * <p>Source, decoding and sink are the same as in the stock Flink SQL job: Kafka source, Flink's
 * JSON format with the Yahoo Streaming Benchmark's ad-event schema (harness/ysb/sql/ddl_kafka.sql), exactly-once
 * Kafka sink with Flink's JSON format. The ad -> campaign map is the table {@code campaigns} in PostgreSQL on this
 * machine, which the stock job reads through its lookup join; {@link #campaigns} reads the same table, from the
 * database the harness names (--campaigns-conf).
 * Throughput differences therefore come from what happens between {@link #events} and
 * {@link #sink}.
 */
public final class Plumbing {
    /** Maximum parallelism, i.e. the number of key groups. Fixed so that rescaling keeps key groups. */
    public static final int MAX_PARALLELISM = 128;

    /** Field positions in an event row returned by {@link #events} (all STRING except EVENT_TIME, BIGINT ms). */
    public static final int USER_ID = 0, PAGE_ID = 1, AD_ID = 2, AD_TYPE = 3, EVENT_TYPE = 4, EVENT_TIME = 5,
        IP_ADDRESS = 6;

    /** The ad-event row: YSB's fields, as the stock SQL job's source table declares them. */
    public static final RowType EVENT_ROW = row(
        new String[] {"user_id", "page_id", "ad_id", "ad_type", "event_type", "event_time", "ip_address"},
        new LogicalType[] {varchar(), varchar(), varchar(), varchar(), varchar(), new BigIntType(), varchar()});

    /** The database of the recorded streams (ysb_dev), read when the harness names no other (no --campaigns-conf). */
    static final String DEV_URL = "jdbc:postgresql://localhost:5432/ysb_dev", DEV_USER = "ysb", DEV_PASSWORD = "ysb";

    private Plumbing() {}

    /**
     * Parsed program arguments: --job-name, --sink kafka|blackhole, --output-topic (for kafka),
     * --source kafka, --input-topic, and --campaigns-conf (the campaigns database, see {@link #campaigns}).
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
     * All ad events. Each element is a row of {@link #EVENT_ROW}: user_id, page_id, ad_id, ad_type, event_type and
     * ip_address as StringData, event_time as a long (epoch milliseconds; YSB writes it as a JSON string, which Flink's
     * JSON format reads as BIGINT). The stream carries Flink's watermark exactly as the stock SQL job declares it
     * (WATERMARK FOR ts AS ts - 4 s with ts = event_time, harness/ysb/sql/ddl_kafka.sql): per source split (Kafka
     * partition), the largest event time seen minus {@link #WATERMARK_DELAY_MS}; at an operator, the minimum over its
     * inputs. Use it (event-time timers, {@code ctx.timerService().currentWatermark()}); do not generate watermarks
     * yourself. Flink emits a final watermark when the bounded input ends.
     *
     * <p>The source is a Kafka topic read from the earliest to the latest offset at start-up, decoded with Flink's
     * JSON format, for the correctness gate (--input-topic, the gate topic) and the benchmark (the benchmark topic).
     */
    public static DataStream<RowData> events(StreamExecutionEnvironment env, Map<String, String> a) {
        KafkaSource<RowData> source = KafkaSource.<RowData>builder()
            .setBootstrapServers("localhost:9092")
            .setTopics(a.get("input-topic"))
            .setGroupId(a.get("job-name"))
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setBounded(a.containsKey("stop-offsets") ? stopAt(a) : OffsetsInitializer.latest())
            .setValueOnlyDeserializer(deserializer())
            .build();
        return env.fromSource(source, watermarks(), "kafka").name("events");
    }

    /** Watermark delay of the stock SQL job's source (WATERMARK FOR dateTime AS dateTime - INTERVAL '4' SECOND). */
    public static final long WATERMARK_DELAY_MS = 4000;

    /** Flink's JSON format for the ad-event row, as the stock SQL job's source decodes it. */
    static JsonParserRowDataDeserializationSchema deserializer() {
        return new JsonParserRowDataDeserializationSchema(
            EVENT_ROW, InternalTypeInfo.of(EVENT_ROW), false, false, TimestampFormat.SQL);
    }

    /** Event time of an event row (milliseconds): its event_time. */
    public static long eventTime(RowData r) {
        return r.getLong(EVENT_TIME);
    }

    /**
     * The campaigns table (ad_id -> campaign_id), read with one query from the PostgreSQL database the harness configures
     * for this run, exactly as the stock job's lookup join loads it into its full cache: {@code a} is the job's parsed
     * arguments ({@link #args}; the map is serializable, so an operator can keep it and call this in {@code open()}).
     * The table is static during a run, but it is external data: read it at run time, do not write it into the job.
     */
    public static Map<String, String> campaigns(Map<String, String> a) {
        java.util.Properties p = new java.util.Properties();
        p.setProperty("url", DEV_URL);
        p.setProperty("user", DEV_USER);
        p.setProperty("password", DEV_PASSWORD);
        String conf = a.get("campaigns-conf");
        if (conf != null) {
            try (java.io.Reader r = java.nio.file.Files.newBufferedReader(java.nio.file.Path.of(conf))) {
                p.load(r);
            } catch (java.io.IOException e) {
                throw new IllegalStateException("reading the campaigns database settings " + conf, e);
            }
        }
        return campaigns(p.getProperty("url"), p.getProperty("user"), p.getProperty("password"));
    }

    static Map<String, String> campaigns(String url, String user, String password) {
        Map<String, String> m = new HashMap<>();
        java.util.Properties p = new java.util.Properties();
        p.setProperty("user", user);
        p.setProperty("password", password);
        try {
            // the PostgreSQL driver is in Flink's lib/ (as for the stock job's JDBC connector)
            java.sql.Driver d = (java.sql.Driver) Class.forName("org.postgresql.Driver").getDeclaredConstructor().newInstance();
            try (java.sql.Connection c = d.connect(url, p);
                 java.sql.Statement st = c.createStatement();
                 java.sql.ResultSet rs = st.executeQuery("SELECT ad_id, campaign_id FROM campaigns")) {
                while (rs.next()) {
                    m.put(rs.getString(1), rs.getString(2));
                }
            }
        } catch (ReflectiveOperationException | java.sql.SQLException e) {
            throw new IllegalStateException("reading the campaigns table from " + url, e);
        }
        return m;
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
