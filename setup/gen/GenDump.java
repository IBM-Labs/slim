import com.github.nexmark.flink.NexmarkConfiguration;
import com.github.nexmark.flink.generator.GeneratorConfig;
import com.github.nexmark.flink.generator.NexmarkGenerator;
import com.github.nexmark.flink.model.Event;
import java.io.*;
import java.nio.file.*;
import java.util.*;

public class GenDump {
  public static void main(String[] a) throws Exception {
    long n = Long.parseLong(a[0]); int parts = Integer.parseInt(a[1]); long base = Long.parseLong(a[2]);
    int[] split = new int[parts]; for (int p = 0; p < parts; p++) split[p] = p;
    if (a.length > 4) for (String l : Files.readAllLines(Paths.get(a[4]))) {
      if (l.isBlank() || l.startsWith("#")) continue; String[] f = l.trim().split("\\s+"); split[Integer.parseInt(f[0])] = Integer.parseInt(f[1]);
    }
    NexmarkConfiguration c = new NexmarkConfiguration();
    c.firstEventRate = 100_000; c.nextEventRate = 100_000; c.numEvents = n; c.numEventGenerators = parts;
    List<NexmarkGenerator> gens = new ArrayList<>();
    for (GeneratorConfig s : new GeneratorConfig(c, base, 1, n, n, 1).split(parts)) gens.add(new NexmarkGenerator(s));
    try (PrintWriter w = new PrintWriter(new BufferedWriter(new FileWriter(a[3]), 1 << 20))) {
      for (boolean any = true; any; ) {
        any = false;
        for (int p = 0; p < parts; p++) {
          NexmarkGenerator g = gens.get(split[p]); if (!g.hasNext()) continue; any = true;
          Event e = g.next().event; w.print(p); w.print('\t'); w.println(Dump.json(e));
        }
      }
    }
  }
}
