package exp2.readall;

import org.apache.flink.formats.common.TimestampFormat;
import org.apache.flink.formats.json.JsonRowDataDeserializationSchema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeParser;
import org.apache.flink.types.RowKind;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.Writer;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public final class CommitConsumer {
    private CommitConsumer() {}

    static final class Visibility {
        private final ArrayDeque<long[]> samples = new ArrayDeque<>();
        private long lastLso = -1;

        synchronized boolean observe(long t, long lso) {
            if (lso <= lastLso) {
                return false;
            }
            lastLso = lso;
            samples.addLast(new long[] {t, lso});
            return true;
        }

        synchronized long visible(long o, long r) {
            while (!samples.isEmpty() && samples.peekFirst()[1] <= o) {
                samples.pollFirst();
            }
            long[] s = samples.peekFirst();
            return s != null && s[0] < r ? s[0] : r;
        }
    }

    static final class Hist {
        final long[] h = new long[Latency.BUCKETS];
        long n;
        long max;

        void add(long v) {
            if (v < 0) {
                v = 0;
            }
            h[Latency.bucket(v)]++;
            n++;
            max = Math.max(max, v);
        }

        long quantile(double q) {
            if (n == 0) {
                return -1;
            }
            long rank = Math.max(1, (long) Math.ceil(q * n)), c = 0;
            for (int b = 0; b < h.length; b++) {
                c += h[b];
                if (c >= rank) {
                    return Latency.lower(b);
                }
            }
            return max;
        }
    }

    static Map<String, String> args(String[] a) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i + 1 < a.length; i += 2) {
            m.put(a[i].replaceFirst("^--", ""), a[i + 1]);
        }
        for (String k : new String[] {"bootstrap", "topic", "spec", "schema", "out", "stop"}) {
            if (!m.containsKey(k)) {
                throw new IllegalArgumentException("missing --" + k);
            }
        }
        return m;
    }

    static Properties consumerProps(String bootstrap, String clientId) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "20000");
        p.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1");
        p.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "20");
        p.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, String.valueOf(64 << 20));
        p.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, String.valueOf(16 << 20));
        return p;
    }

    public static void main(String[] argv) throws Exception {
        Map<String, String> a = args(argv);
        String topic = a.get("topic");
        long lsoPollMs = Long.parseLong(a.getOrDefault("lso-poll-ms", "10"));
        long maxMs = Long.parseLong(a.getOrDefault("max-s", "3600")) * 1000;
        long drainMs = Long.parseLong(a.getOrDefault("drain-s", "180")) * 1000;
        File stop = new File(a.get("stop"));
        String out = a.get("out");
        new File(out).mkdirs();
        Properties spec = new Properties();
        try (InputStream in = new FileInputStream(a.get("spec"))) {
            spec.load(in);
        }
        spec.setProperty("out", out);
        LogicalType lt = LogicalTypeParser.parse(a.get("schema"), CommitConsumer.class.getClassLoader());
        RowType type = (RowType) lt;
        JsonRowDataDeserializationSchema json = new JsonRowDataDeserializationSchema(type, InternalTypeInfo.of(type),
            false, false, TimestampFormat.SQL);
        json.open(null);
        GenericRowData tombstone = new GenericRowData(RowKind.DELETE, type.getFieldCount());
        long t0 = System.currentTimeMillis();

        KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(consumerProps(a.get("bootstrap"), "commit-consumer-" + topic),
            new ByteArrayDeserializer(), new ByteArrayDeserializer());
        List<PartitionInfo> infos = null;
        while (infos == null || infos.isEmpty()) {
            infos = c.partitionsFor(topic, Duration.ofSeconds(10));
            if (infos == null || infos.isEmpty()) {
                if (System.currentTimeMillis() - t0 > 120_000) {
                    throw new IllegalStateException("topic " + topic + " has no partitions after 120 s");
                }
                Thread.sleep(500);
            }
        }
        int np = 0;
        for (PartitionInfo i : infos) {
            np = Math.max(np, i.partition() + 1);
        }
        List<TopicPartition> parts = new ArrayList<>();
        for (int i = 0; i < np; i++) {
            parts.add(new TopicPartition(topic, i));
        }
        c.assign(parts);
        c.seekToBeginning(parts);
        Visibility[] vis = new Visibility[np];
        Latency.Recorder[] rec = new Latency.Recorder[np];
        String job = spec.getProperty("job", topic);
        for (int i = 0; i < np; i++) {
            vis[i] = new Visibility();
            rec[i] = new Latency.Recorder(spec, type, job, "kafka:" + topic, i, 0, null);
        }

        long[] samplerStats = new long[4];
        Writer lsoLog = new FileWriter(out + "/lso.txt");
        Thread sampler = new Thread(() -> {
            try (KafkaConsumer<byte[], byte[]> s = new KafkaConsumer<>(consumerProps(a.get("bootstrap"), "commit-lso-" + topic),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
                long last = System.currentTimeMillis();
                while (!Thread.currentThread().isInterrupted()) {
                    long start = System.currentTimeMillis();
                    try {
                        Map<TopicPartition, Long> end = s.endOffsets(parts, Duration.ofSeconds(5));
                        long t = System.currentTimeMillis();
                        synchronized (samplerStats) {
                            samplerStats[0]++;
                            samplerStats[1] = Math.max(samplerStats[1], t - last);
                            for (Map.Entry<TopicPartition, Long> e : end.entrySet()) {
                                int p = e.getKey().partition();
                                if (vis[p].observe(t, e.getValue())) {
                                    samplerStats[3]++;
                                    lsoLog.write("L " + t + " " + p + " " + e.getValue() + "\n");
                                }
                            }
                        }
                        last = t;
                    } catch (org.apache.kafka.common.errors.InterruptException e) {
                        return;
                    } catch (Exception e) {
                        synchronized (samplerStats) {
                            samplerStats[2]++;
                        }
                    }
                    long sleep = start + lsoPollMs - System.currentTimeMillis();
                    if (sleep > 0) {
                        try {
                            Thread.sleep(sleep);
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                }
            }
        }, "lso-sampler");
        sampler.setDaemon(true);
        sampler.start();

        Hist lag = new Hist();
        long records = 0, values = 0, tombstones = 0, parseErrors = 0, polls = 0;
        long firstVisible = Long.MAX_VALUE, lastVisible = Long.MIN_VALUE, lastFlush = 0;
        Map<TopicPartition, Long> target = null;
        long stopSeen = 0;
        boolean drained = false, timedOut = false;
        while (true) {
            long now = System.currentTimeMillis();
            if (target == null && (stop.exists() || now - t0 > maxMs)) {
                stopSeen = now;
                timedOut = !stop.exists();
                target = c.endOffsets(parts, Duration.ofSeconds(30));
            }
            if (target != null) {
                boolean done = true;
                for (TopicPartition tp : parts) {
                    if (c.position(tp) < target.get(tp)) {
                        done = false;
                        break;
                    }
                }
                if (done) {
                    drained = true;
                    break;
                }
                if (now - stopSeen > drainMs) {
                    break;
                }
            }
            ConsumerRecords<byte[], byte[]> batch = c.poll(Duration.ofMillis(100));
            long r = System.currentTimeMillis();
            polls++;
            for (ConsumerRecord<byte[], byte[]> x : batch) {
                int p = x.partition();
                long v = vis[p].visible(x.offset(), r);
                lag.add(r - v);
                records++;
                firstVisible = Math.min(firstVisible, v);
                lastVisible = Math.max(lastVisible, v);
                if (x.value() == null) {
                    tombstones++;
                    rec[p].onRow(tombstone, v);
                    continue;
                }
                RowData row;
                try {
                    row = json.deserialize(x.value());
                } catch (IOException e) {
                    parseErrors++;
                    continue;
                }
                if (row == null) {
                    parseErrors++;
                    continue;
                }
                values++;
                rec[p].onRow(row, v);
            }
            if (r - lastFlush >= 1000) {
                lastFlush = r;
                for (Latency.Recorder x : rec) {
                    x.flushIfDue();
                }
                synchronized (samplerStats) {
                    lsoLog.flush();
                }
            }
        }
        sampler.interrupt();
        sampler.join(10_000);
        Map<String, Long> pos = new HashMap<>(), tgt = new HashMap<>();
        for (TopicPartition tp : parts) {
            pos.put(String.valueOf(tp.partition()), c.position(tp));
            if (target != null) {
                tgt.put(String.valueOf(tp.partition()), target.get(tp));
            }
        }
        c.close();
        for (Latency.Recorder x : rec) {
            x.close();
        }
        synchronized (samplerStats) {
            lsoLog.close();
        }
        long cpuNs = ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime();
        StringBuilder s = new StringBuilder("{");
        s.append("\"topic\": \"").append(topic).append("\", \"partitions\": ").append(np)
            .append(", \"started_ms\": ").append(t0).append(", \"stop_seen_ms\": ").append(stopSeen)
            .append(", \"ended_ms\": ").append(System.currentTimeMillis())
            .append(", \"drained\": ").append(drained).append(", \"timed_out\": ").append(timedOut)
            .append(", \"records\": ").append(records).append(", \"values\": ").append(values)
            .append(", \"tombstones\": ").append(tombstones).append(", \"parse_errors\": ").append(parseErrors)
            .append(", \"polls\": ").append(polls)
            .append(", \"first_visible_ms\": ").append(firstVisible == Long.MAX_VALUE ? "null" : String.valueOf(firstVisible))
            .append(", \"last_visible_ms\": ").append(lastVisible == Long.MIN_VALUE ? "null" : String.valueOf(lastVisible))
            .append(", \"receive_minus_visible_ms\": {\"n\": ").append(lag.n).append(", \"p50\": ").append(lag.quantile(.5))
            .append(", \"p99\": ").append(lag.quantile(.99)).append(", \"p999\": ").append(lag.quantile(.999))
            .append(", \"max\": ").append(lag.max).append("}");
        synchronized (samplerStats) {
            s.append(", \"lso_sampler\": {\"poll_ms\": ").append(lsoPollMs).append(", \"polls\": ").append(samplerStats[0])
                .append(", \"max_gap_ms\": ").append(samplerStats[1]).append(", \"errors\": ").append(samplerStats[2])
                .append(", \"advances\": ").append(samplerStats[3]).append("}");
        }
        s.append(", \"positions\": ").append(jsonMap(pos)).append(", \"targets\": ").append(jsonMap(tgt))
            .append(", \"cpu_s\": ").append(String.format("%.2f", cpuNs / 1e9)).append("}\n");
        try (Writer w = new FileWriter(out + "/consumer.json")) {
            w.write(s.toString());
        }
        System.out.print(s);
        System.exit(drained ? 0 : 3);
    }

    private static String jsonMap(Map<String, Long> m) {
        StringBuilder b = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, Long> e : m.entrySet()) {
            if (!first) {
                b.append(", ");
            }
            b.append('"').append(e.getKey()).append("\": ").append(e.getValue());
            first = false;
        }
        return b.append('}').toString();
    }
}
