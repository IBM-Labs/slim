import com.github.nexmark.flink.NexmarkConfiguration;
import com.github.nexmark.flink.generator.GeneratorConfig;
import com.github.nexmark.flink.generator.NexmarkGenerator;
import com.github.nexmark.flink.model.*;
import java.io.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;

public class Dump {
  static final DateTimeFormatter F = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC);
  static String ts(Instant t) { long m = t.toEpochMilli(); String f = String.format("%03d", m % 1000).replaceAll("0+$", ""); return F.format(t) + (f.isEmpty() ? "" : "." + f); }
  static String q(String s) { StringBuilder b = new StringBuilder("\""); for (char c : s.toCharArray()) { if (c == '"' || c == '\\') b.append('\\'); b.append(c);} return b.append('"').toString(); }
  public static void main(String[] a) throws Exception {
    long N = Long.parseLong(a[0]); int P = Integer.parseInt(a[1]);
    NexmarkConfiguration c = new NexmarkConfiguration(); c.firstEventRate = 100_000; c.nextEventRate = 100_000; c.numEvents = N; c.numEventGenerators = P;
    GeneratorConfig g = new GeneratorConfig(c, 1_793_577_600_000L, 1, N, N, 1);
    List<NexmarkGenerator> gens = new ArrayList<>(); for (GeneratorConfig s : g.split(P)) gens.add(new NexmarkGenerator(s));
    long win = a.length > 3 ? Long.parseLong(a[3]) : -1;
    try (PrintWriter w = new PrintWriter(new BufferedWriter(new FileWriter(a[2]), 1 << 20))) {
      if (win > 0) {
        List<List<String>> heads = new ArrayList<>(), tails = new ArrayList<>();
        List<GeneratorConfig> sp = g.split(P);
        for (int p = 0; p < P; p++) {
          NexmarkGenerator gen = gens.get(p); long total = sp.get(p).maxEvents, i = 0;
          List<String> h = new ArrayList<>(), t = new ArrayList<>();
          while (gen.hasNext()) { Event e = gen.next().event; if (i < win) h.add(json(e)); else if (i >= total - win) t.add(json(e)); i++; }
          heads.add(h); tails.add(t);
        }
        for (List<List<String>> part : List.of(heads, tails)) {
          int max = part.stream().mapToInt(List::size).max().orElse(0);
          for (int k = 0; k < max; k++) for (int p = 0; p < P; p++) if (k < part.get(p).size()) { w.print(p); w.print('\t'); w.println(part.get(p).get(k)); }
        }
        return;
      }
      boolean any = true;
      while (any) { any = false;
        for (int p = 0; p < P; p++) { NexmarkGenerator gen = gens.get(p); if (!gen.hasNext()) continue; any = true;
          Event e = gen.next().event; String j = json(e);
          w.print(p); w.print('\t'); w.println(j);
        }
      }
    }
  }
  static String json(Event e) {
          String j;
          if (e.newPerson != null) { Person x = e.newPerson;
            j = "{\"event_type\":0,\"person\":{\"id\":"+x.id+",\"name\":"+q(x.name)+",\"emailAddress\":"+q(x.emailAddress)+",\"creditCard\":"+q(x.creditCard)+",\"city\":"+q(x.city)+",\"state\":"+q(x.state)+",\"dateTime\":"+q(ts(x.dateTime))+",\"extra\":"+q(x.extra)+"},\"auction\":null,\"bid\":null}";
          } else if (e.newAuction != null) { Auction x = e.newAuction;
            j = "{\"event_type\":1,\"person\":null,\"auction\":{\"id\":"+x.id+",\"itemName\":"+q(x.itemName)+",\"description\":"+q(x.description)+",\"initialBid\":"+x.initialBid+",\"reserve\":"+x.reserve+",\"dateTime\":"+q(ts(x.dateTime))+",\"expires\":"+q(ts(x.expires))+",\"seller\":"+x.seller+",\"category\":"+x.category+",\"extra\":"+q(x.extra)+"},\"bid\":null}";
          } else { Bid x = e.bid;
            j = "{\"event_type\":2,\"person\":null,\"auction\":null,\"bid\":{\"auction\":"+x.auction+",\"bidder\":"+x.bidder+",\"price\":"+x.price+",\"channel\":"+q(x.channel)+",\"url\":"+q(x.url)+",\"dateTime\":"+q(ts(x.dateTime))+",\"extra\":"+q(x.extra)+"}}";
          }
          return j;
  }
}
