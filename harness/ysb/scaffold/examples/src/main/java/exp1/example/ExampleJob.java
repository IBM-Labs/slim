package exp1.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Runs {@link OwnedStateCounter} on bidder ids of a bids topic and writes "bidder=count" upserts to
 * a Kafka topic, exactly once. Arguments: INPUT_TOPIC OUTPUT_TOPIC JOB_NAME.
 */
public final class ExampleJob {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setMaxParallelism(128);
        KafkaSource<String> source = KafkaSource.<String>builder()
            .setBootstrapServers("localhost:9092").setTopics(args[0]).setGroupId(args[2])
            .setStartingOffsets(OffsetsInitializer.earliest()).setBounded(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        KafkaSink<String> sink = KafkaSink.<String>builder()
            .setBootstrapServers("localhost:9092")
            .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
                .setTopic(args[1]).setValueSerializationSchema(new SimpleStringSchema()).build())
            .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
            .setTransactionalIdPrefix(args[2])
            .setProperty("transaction.timeout.ms", "900000")
            .build();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka")
            .map(ExampleJob::bidder).returns(Types.LONG)
            .keyBy(k -> k)
            .transform("count", Types.STRING, new OwnedStateCounter())
            .sinkTo(sink);
        env.execute(args[2]);
    }

    private static Long bidder(String json) {
        int i = json.indexOf("\"bidder\":") + 9;
        int j = i;
        while (Character.isDigit(json.charAt(j))) {
            j++;
        }
        return Long.parseLong(json.substring(i, j));
    }
}
