package exp2.candidate;

import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.common.TimestampFormat;
import org.apache.flink.formats.json.JsonParserRowDataDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

import java.time.Duration;
import java.util.Map;

/**
 * Allowed lateness L for a SLIM job (harness/lateness/README.md; paper Section 3.4): added by
 * harness/lateness/apply_lateness.py, not written by the agent.
 *
 * <p>The job's events pass through {@link Lag} right after the source: records and their timestamps unchanged, every
 * watermark W lowered to W - L (the end-of-input watermark stays Long.MAX_VALUE, so every key still closes at the
 * end). Everything downstream then decides on W - L: an operator that evicts a key once its watermark passes the key's
 * closing time e_k now evicts it once W passes e_k + L, and a guard that compares a record with its operator's
 * watermark now fires only on a record at or behind W - L. The minimum over inputs is Flink's, unchanged:
 * min_i(W_i - L) = min_i(W_i) - L. t4 has no window (a window keeps the query's own delay, Section 3.4: this lag must
 * not be applied to a job whose windows decide on the watermark).
 *
 * <p>STEP_MS > 0 (the sweep's default, README.md "Watermark granularity"): W is the source's own definition, the
 * largest event time of the split minus 4 s (Plumbing.WATERMARK_DELAY_MS), computed here on every record and emitted
 * whenever it has advanced by STEP_MS, instead of Flink's periodic emission every 200 ms of processing time, which on a
 * full-speed replay (event time about 10^4 times faster than real time) lags by tens of minutes of event time and
 * would dwarf L. Valid only if each source subtask reads exactly one split (the sweep: 4 partitions at parallelism 4)
 * and Lag is chained to the source; upstream watermarks are still forwarded (lowered) when they are ahead.
 * STEP_MS = 0: Flink's periodic watermark, lowered by L.
 */
public final class Lateness {
    /** L in milliseconds, fixed when the jar is built (apply_lateness.py --lateness-ms). */
    public static final long L_MS = 0L;
    /** Event-time step of the per-record watermark (apply_lateness.py --watermark-step-ms); 0: Flink's periodic one. */
    public static final long STEP_MS = 0L;
    /** Source watermark alignment (apply_lateness.py --align-drift-ms, --align-update-ms); 0: none (Plumbing's source). */
    public static final long ALIGN_DRIFT_MS = 0L;
    public static final long ALIGN_UPDATE_MS = 1000L;

    /**
     * Plumbing.events(env, a) with Flink's source watermark alignment (group "lateness", max drift ALIGN_DRIFT_MS,
     * update interval ALIGN_UPDATE_MS): a split whose watermark runs more than the drift ahead of the slowest split
     * is paused, so that the splits cannot drift apart in event time at replay speed. The same source otherwise (topic,
     * group id, offsets, JSON decoding, Plumbing's own per-split watermark max - 4 s); stock Flink's Kafka table gets the
     * same alignment through its scan.watermark.alignment.* options (run.py BS_WM_ALIGN). Without alignment, or with
     * --stop-offsets (pause tests only), this is Plumbing.events itself.
     */
    public static DataStream<RowData> events(StreamExecutionEnvironment env, Map<String, String> a) {
        if (ALIGN_DRIFT_MS <= 0 || a.containsKey("stop-offsets")) {
            return Plumbing.events(env, a);
        }
        KafkaSource<RowData> source = KafkaSource.<RowData>builder()
            .setBootstrapServers("localhost:9092")
            .setTopics(a.get("input-topic"))
            .setGroupId(a.get("job-name"))
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setBounded(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new JsonParserRowDataDeserializationSchema(
                Plumbing.EVENT_TYPE_ROW, InternalTypeInfo.of(Plumbing.EVENT_TYPE_ROW), false, false, TimestampFormat.SQL))
            .build();
        return env.fromSource(source, Plumbing.watermarks().withWatermarkAlignment("lateness",
            Duration.ofMillis(ALIGN_DRIFT_MS), Duration.ofMillis(ALIGN_UPDATE_MS)), "kafka").name("events");
    }

    private Lateness() {}

    /** The job's events with every watermark lowered by L. */
    public static DataStream<RowData> lag(DataStream<RowData> events) {
        return events.transform("lateness-" + L_MS + "ms", events.getType(), new Lag(L_MS, STEP_MS));
    }

    /** W - L, saturating; the final watermark (Long.MAX_VALUE) is kept. */
    static long lower(long w, long l) {
        if (w == Long.MAX_VALUE) {
            return w;
        }
        return w < Long.MIN_VALUE + l ? Long.MIN_VALUE : w - l;
    }

    /** Forwards records unchanged and every watermark lowered by L (chained to the source: no shuffle). */
    static final class Lag extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData> {
        private final long l;
        private final long step;
        private transient long max;
        private transient long emitted;

        Lag(long l, long step) {
            this.l = l;
            this.step = step;
        }

        @Override
        public void open() throws Exception {
            super.open();
            max = Long.MIN_VALUE;
            emitted = Long.MIN_VALUE;
        }

        @Override
        public void processElement(StreamRecord<RowData> element) {
            output.collect(element);
            if (step > 0 && element.hasTimestamp() && element.getTimestamp() > max) {
                max = element.getTimestamp();
                long w = lower(max - Plumbing.WATERMARK_DELAY_MS, l);
                if (emitted == Long.MIN_VALUE || w >= emitted + step) {
                    emit(w);
                }
            }
        }

        @Override
        public void processWatermark(Watermark mark) {
            // no timers here: the watermark is only forwarded (lowered), not used
            if (step == 0) {
                output.emitWatermark(l == 0 ? mark : new Watermark(lower(mark.getTimestamp(), l)));
            } else {
                long w = lower(mark.getTimestamp(), l);
                if (w > emitted) {
                    emit(w);
                }
            }
        }

        private void emit(long w) {
            emitted = w;
            output.emitWatermark(new Watermark(w));
        }
    }
}
