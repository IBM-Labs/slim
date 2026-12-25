package exp2.candidate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Set-aside policy for the allowed-lateness sweep (harness/lateness/README.md), as dropmode's GuardDrop (review pass 3)
 * but cheap enough for millions of records: a guard that fires sets the record aside (the caller skips it) and calls
 * {@link #setAside}, which counts it per (day of the record, zone), the key t4's answer is grouped by. The first 100
 * reports are logged as "GUARD-DROP message" (the call site builds its message only while {@link #logNext} is true,
 * so that setting aside millions of records costs a counter, not a string each); the counts are written, at most once a second while they change and at
 * JVM exit, to guard-drop-counts-PID.json next to the TaskManager log (FLINK_LOG_DIR, inside the run directory):
 * {"total": n, "logged": k, "by_day_zone": {"yyyy-MM-dd|zone": n, ...}}. The exactness check (lateness_check.py)
 * subtracts them from the exact answer on the whole input: that is the exact answer on the admitted input, because t4's
 * records are interchangeable within a (day, zone) group. Static, so shared by the subtasks of one TaskManager JVM (the
 * harness runs one TaskManager per run, a fresh one per run; a restarted job would count twice, and the harness fails
 * a run that restarts).
 */
final class GuardDrop {
    private static final Logger LOG = LoggerFactory.getLogger(GuardDrop.class);
    private static final int LOG_FIRST = 100;
    private static final Map<Long, LongAdder> COUNTS = new ConcurrentHashMap<>();     // day << 32 | zone (32 bits)
    private static final Map<String, LongAdder> OTHER = new ConcurrentHashMap<>();    // a zone that is not a 32-bit number
    private static final long NULL_ZONE = 0x80000000L;
    /** The query's time bucket (apply_lateness.py --query): t4 days, t5 hours (3,600,000 ms), t6 minutes (60,000 ms). */
    static final long BUCKET_MS = 86_400_000L;
    private static final DateTimeFormatter HOUR = DateTimeFormatter.ofPattern("yyyy-MM-dd HH");
    private static final DateTimeFormatter MINUTE = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");
    private static final AtomicLong TOTAL = new AtomicLong();
    private static final AtomicLong LOGGED = new AtomicLong();
    private static volatile boolean dirty;
    private static volatile long written = -1;

    static {
        Thread t = new Thread(GuardDrop::loop, "guard-drop-counts");
        t.setDaemon(true);
        t.start();
        Runtime.getRuntime().addShutdownHook(new Thread(GuardDrop::write, "guard-drop-counts-exit"));
    }

    private GuardDrop() {}

    /** Whether the next report is logged (the call site passes its message only then, else null). */
    static boolean logNext() {
        return LOGGED.get() < LOG_FIRST;
    }

    /** One record set aside: its day (days since 1970-01-01, the record's event time / 86,400,000) and zone. */
    static void setAside(long bucket, Object zone, String message) {
        setAside(bucket, zone, 1, message);
    }

    /** n records set aside (a guard on a pre-aggregated partial count of n records of one (day, zone)). */
    static void setAside(long bucket, Object zone, long n, String message) {
        long epochDay = bucket;   // the bucket number: days (t4) or hours (t5) since 1970-01-01, see BUCKET_MS
        if (zone == null || (zone instanceof Number && ((Number) zone).longValue() == ((Number) zone).intValue()
                && ((Number) zone).intValue() != Integer.MIN_VALUE)) {
            long z = zone == null ? NULL_ZONE : ((Number) zone).intValue() & 0xffffffffL;
            COUNTS.computeIfAbsent((epochDay << 32) | z, k -> new LongAdder()).add(n);
        } else {
            OTHER.computeIfAbsent(fmt(epochDay) + "|" + zone, k -> new LongAdder()).add(n);
        }
        TOTAL.addAndGet(n);
        dirty = true;
        if (message != null && LOGGED.incrementAndGet() <= LOG_FIRST) {
            LOG.warn("GUARD-DROP {}", message);
        }
    }

    /** The day of an event time (ms), for {@link #setAside}. */
    static long minute(long eventTimeMs) {
        return Math.floorDiv(eventTimeMs, 60_000L);
    }

    static long hour(long eventTimeMs) {
        return Math.floorDiv(eventTimeMs, 3_600_000L);
    }

    /** The text of a bucket as the query writes it: yyyy-MM-dd (t4), yyyy-MM-dd HH (t5), yyyy-MM-dd HH:mm (t6). */
    static String fmt(long bucket) {
        if (BUCKET_MS == 86_400_000L) {
            return LocalDate.ofEpochDay(bucket).toString();
        }
        return LocalDateTime.ofEpochSecond(bucket * (BUCKET_MS / 1000), 0, ZoneOffset.UTC).format(BUCKET_MS == 60_000L ? MINUTE : HOUR);
    }

    static long day(long eventTimeMs) {
        return Math.floorDiv(eventTimeMs, 86_400_000L);
    }

    private static void loop() {
        while (true) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                return;
            }
            if (dirty) {
                write();
            }
        }
    }

    private static synchronized void write() {
        dirty = false;
        long total = TOTAL.get();
        if (total == written) {
            return;
        }
        StringBuilder b = new StringBuilder("{\"total\": ").append(total).append(", \"logged\": ")
            .append(Math.min(LOGGED.get(), LOG_FIRST)).append(", \"by_day_zone\": {");
        String sep = "";
        TreeMap<String, Long> all = new TreeMap<>();
        for (Map.Entry<Long, LongAdder> e : COUNTS.entrySet()) {
            long k = e.getKey(), z = k & 0xffffffffL;
            all.merge(fmt(k >> 32) + "|" + (z == NULL_ZONE ? "null" : String.valueOf((int) z)), e.getValue().sum(), Long::sum);
        }
        for (Map.Entry<String, LongAdder> e : OTHER.entrySet()) {
            all.merge(e.getKey(), e.getValue().sum(), Long::sum);
        }
        for (Map.Entry<String, Long> e : all.entrySet()) {
            b.append(sep).append('"').append(e.getKey()).append("\": ").append(e.getValue());
            sep = ", ";
        }
        b.append("}}\n");
        try {
            File dir = logDir();
            File tmp = new File(dir, "guard-drop-counts-" + ProcessHandle.current().pid() + ".json.tmp");
            Files.write(tmp.toPath(), b.toString().getBytes(StandardCharsets.UTF_8));
            Files.move(tmp.toPath(), new File(dir, "guard-drop-counts-" + ProcessHandle.current().pid() + ".json").toPath(),
                StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            written = total;
        } catch (IOException e) {
            LOG.warn("GUARD-DROP counts not written: {}", e.toString());
        }
    }

    private static File logDir() {
        String f = System.getProperty("log.file");
        if (f != null && new File(f).getParentFile() != null) {
            return new File(f).getParentFile();
        }
        String d = System.getenv("FLINK_LOG_DIR");
        return new File(d != null ? d : System.getProperty("java.io.tmpdir"));
    }
}
