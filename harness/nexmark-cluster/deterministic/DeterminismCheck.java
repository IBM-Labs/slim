import com.github.nexmark.flink.generator.GeneratorConfig;
import com.github.nexmark.flink.generator.NexmarkGenerator;
import com.github.nexmark.flink.source.BenchNexmarkSource;
import com.github.nexmark.flink.source.NexmarkSource;

import java.lang.management.ManagementFactory;
import java.security.MessageDigest;
import java.util.List;

public final class DeterminismCheck {
    public static void main(String[] a) throws Exception {
        int n = a.length > 0 ? Integer.parseInt(a[0]) : 200000, r = a.length > 1 ? Integer.parseInt(a[1]) : 12345;
        NexmarkSource s = BenchNexmarkSource.create(100_000_000L, 100_000_000L, false, 10_000_000, 4, null);
        java.lang.reflect.Field f = NexmarkSource.class.getDeclaredField("config");
        f.setAccessible(true);
        GeneratorConfig c = (GeneratorConfig) f.get(s);
        List<GeneratorConfig> splits = c.split(4);
        MessageDigest all = MessageDigest.getInstance("SHA-256"), tail = MessageDigest.getInstance("SHA-256");
        String first = null;
        for (GeneratorConfig sc : splits) {
            NexmarkGenerator g = new NexmarkGenerator(sc);
            for (int i = 0; i < n && g.hasNext(); i++) {
                String e = g.nextEvent().event.toString();
                if (first == null) {
                    first = e;
                }
                all.update(e.getBytes("UTF-8"));
                if (sc == splits.get(0) && i >= r) {
                    tail.update(e.getBytes("UTF-8"));
                }
            }
        }
        MessageDigest rest = MessageDigest.getInstance("SHA-256");
        NexmarkGenerator g = new NexmarkGenerator(splits.get(0), r, -1);
        for (int i = r; i < n && g.hasNext(); i++) {
            rest.update(g.nextEvent().event.toString().getBytes("UTF-8"));
        }
        java.util.function.Function<MessageDigest, String> hex = d -> String.format("%064x", new java.math.BigInteger(1, d.digest()));
        System.out.println("base time " + c.baseTime + " (property " + System.getProperty("nexmark.base.time") + "), seed "
            + System.getProperty("nexmark.seed"));
        System.out.println("first event " + first.substring(0, Math.min(160, first.length())));
        System.out.println("digest of 4 x " + n + " events " + hex.apply(all));
        System.out.println("split 0 restored at event " + r + " = the uninterrupted run's events from there: " + hex.apply(tail).equals(hex.apply(rest)));
        int rounds = Integer.getInteger("gen.rounds", 0);
        for (int k = 0; k < rounds; k++) {
            long t0 = ManagementFactory.getThreadMXBean().getCurrentThreadCpuTime();
            NexmarkGenerator b = new NexmarkGenerator(splits.get(k % 4));
            long sink = 0;
            for (int i = 0; i < n && b.hasNext(); i++) {
                sink += b.nextEvent().event.hashCode() & 1;
            }
            System.out.printf("gen ns/event %.1f%s%n", (ManagementFactory.getThreadMXBean().getCurrentThreadCpuTime() - t0) / (double) n, sink == -1 ? "!" : "");
        }
    }
}
