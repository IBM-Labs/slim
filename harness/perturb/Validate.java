import com.github.nexmark.flink.NexmarkConfiguration;
import com.github.nexmark.flink.generator.GeneratorConfig;
import com.github.nexmark.flink.generator.NexmarkGenerator;
import com.github.nexmark.flink.model.*;
import java.lang.reflect.Method;
import java.security.MessageDigest;
import java.util.*;

public class Validate {
  static final long BASE = 1_793_577_600_000L;

  public static void main(String[] a) throws Exception {
    long N = Long.parseLong(a[0]); int P = Integer.parseInt(a[1]);
    NexmarkConfiguration c = new NexmarkConfiguration(); c.firstEventRate = 100_000; c.nextEventRate = 100_000; c.numEvents = N; c.numEventGenerators = P;
    GeneratorConfig g = new GeneratorConfig(c, BASE, 1, N, N, 1);
    List<GeneratorConfig> sp = g.split(P);
    List<NexmarkGenerator> gens = new ArrayList<>(); for (GeneratorConfig s : sp) gens.add(new NexmarkGenerator(s));
    Method redirect = null;
    try { redirect = Class.forName("com.github.nexmark.flink.generator.Perturb").getMethod("bidRedirect", long.class, GeneratorConfig.class); }
    catch (ClassNotFoundException e) { }
    int inFlight = c.numInFlightAuctions;

    long[] count = new long[P], maxTs = new long[P], lastAuction = new long[P], auctionsSoFar = new long[P];
    Arrays.fill(maxTs, Long.MIN_VALUE); Arrays.fill(lastAuction, Long.MIN_VALUE);
    long events = 0, early = 0, maxShift = 0, late = 0, maxLate = 0, lateOver4s = 0;
    long persons = 0, auctions = 0, bids = 0, pRepeat = 0, aRepeat = 0;
    long pMin = Long.MAX_VALUE, pMax = Long.MIN_VALUE, aMin = Long.MAX_VALUE, aMax = Long.MIN_VALUE;
    long consec = 0, consecPlus1 = 0, consecInc = 0, arrivalPairs = 0, arrivalDec = 0; long prevArrivalAuction = Long.MIN_VALUE;
    long[] redirects = new long[3];
    HashSet<Long> personIds = new HashSet<>();
    HashMap<Long, long[]> auctionInfo = new HashMap<>();
    int nb = (int) Math.min(Integer.MAX_VALUE - 8, N);
    long[] bAuction = new long[nb], bBidder = new long[nb], bTs = new long[nb], bSplitIdx = new long[nb];
    long[] sellers = new long[(int) (N / 10 + 16)]; int ns = 0;
    MessageDigest full = MessageDigest.getInstance("SHA-256"), det = MessageDigest.getInstance("SHA-256");

    boolean any = true;
    while (any) { any = false;
      for (int p = 0; p < P; p++) { NexmarkGenerator gen = gens.get(p); if (!gen.hasNext()) continue; any = true;
        GeneratorConfig cfg = sp.get(p);
        long eventId = gen.getNextEventId();
        long sched = cfg.timestampForEvent(cfg.nextAdjustedEventNumber(count[p]));
        Event e = gen.next().event; count[p]++; events++;
        long ts; String detLine;
        if (e.newPerson != null) { Person x = e.newPerson; ts = x.dateTime.toEpochMilli(); persons++;
          if (!personIds.add(x.id)) pRepeat++; pMin = Math.min(pMin, x.id); pMax = Math.max(pMax, x.id);
          detLine = "P " + x.id + " " + ts;
          full.update((x.id + "|" + x.name + "|" + x.emailAddress + "|" + x.creditCard + "|" + x.city + "|" + x.state + "|" + ts + "|" + x.extra).getBytes());
        } else if (e.newAuction != null) { Auction x = e.newAuction; ts = x.dateTime.toEpochMilli(); auctions++;
          if (auctionInfo.put(x.id, new long[] {p, auctionsSoFar[p], ts, x.expires.toEpochMilli()}) != null) aRepeat++;
          auctionsSoFar[p]++; aMin = Math.min(aMin, x.id); aMax = Math.max(aMax, x.id);
          if (lastAuction[p] != Long.MIN_VALUE) { consec++; if (x.id == lastAuction[p] + 1) consecPlus1++; if (x.id > lastAuction[p]) consecInc++; }
          lastAuction[p] = x.id;
          if (prevArrivalAuction != Long.MIN_VALUE) { arrivalPairs++; if (x.id < prevArrivalAuction) arrivalDec++; }
          prevArrivalAuction = x.id;
          if (ns == sellers.length) sellers = Arrays.copyOf(sellers, ns * 2); sellers[ns++] = x.seller;
          detLine = "A " + x.id + " " + ts;
          full.update((x.id + "|" + x.itemName + "|" + x.description + "|" + x.initialBid + "|" + x.reserve + "|" + ts + "|" + x.expires.toEpochMilli() + "|" + x.seller + "|" + x.category + "|" + x.extra).getBytes());
        } else { Bid x = e.bid; ts = x.dateTime.toEpochMilli();
          int k = redirect == null ? 0 : (Integer) redirect.invoke(null, eventId, cfg); redirects[k]++;
          int i = (int) bids++; bAuction[i] = x.auction; bBidder[i] = x.bidder; bTs[i] = ts; bSplitIdx[i] = ((long) p << 40) | auctionsSoFar[p];
          detLine = "B " + ts + (k == 1 ? " " + x.auction : k == 2 ? " " + x.auction + " " + x.bidder : "");
          full.update((x.auction + "|" + x.bidder + "|" + x.price + "|" + x.channel + "|" + x.url + "|" + ts + "|" + x.extra).getBytes());
        }
        det.update((detLine + "\n").getBytes());
        long shift = sched - ts; if (shift > 0) { early++; maxShift = Math.max(maxShift, shift); }
        if (maxTs[p] != Long.MIN_VALUE && ts < maxTs[p]) { late++; maxLate = Math.max(maxLate, maxTs[p] - ts); if (maxTs[p] - ts > 4000) lateOver4s++; }
        maxTs[p] = Math.max(maxTs[p], ts);
      }
    }

    HashMap<Long, Integer> byAuction = new HashMap<>(), byBidder = new HashMap<>();
    for (int i = 0; i < bids; i++) { byAuction.merge(bAuction[i], 1, Integer::sum); byBidder.merge(bBidder[i], 1, Integer::sum); }
    Set<Long> topAuctions = top(byAuction, 10).keySet(), topBidders = top(byBidder, 10).keySet();
    long topA = top(byAuction, 10).values().stream().mapToLong(Integer::longValue).sum(), topB = top(byBidder, 10).values().stream().mapToLong(Integer::longValue).sum();
    long auctionExists = 0, bidderExists = 0, bothExist = 0, sameSplit = 0, otherSplit = 0, earlierNonHot = 0, earlierNonHotOpenedAfter = 0;
    long beforeOpen = 0, afterExp1s = 0, afterExp60s = 0, topABidsOpenedAfter = 0, topABids = 0;
    for (int i = 0; i < bids; i++) {
      long[] in = auctionInfo.get(bAuction[i]); boolean bx = personIds.contains(bBidder[i]);
      if (in != null) auctionExists++; if (bx) bidderExists++; if (in != null && bx) bothExist++;
      if (in == null) continue;
      if (in[2] > bTs[i]) beforeOpen++;
      if (bTs[i] > in[3] + 1000) afterExp1s++; if (bTs[i] > in[3] + 60_000) afterExp60s++;
      if (topAuctions.contains(bAuction[i])) { topABids++; if (in[2] > bTs[i] + 3000) topABidsOpenedAfter++; continue; }
      int split = (int) (bSplitIdx[i] >>> 40); long soFar = bSplitIdx[i] & ((1L << 40) - 1);
      if (in[0] != split) { otherSplit++; continue; }
      sameSplit++;

      if (in[1] < soFar - (inFlight + 1)) { earlierNonHot++; if (in[2] > bTs[i] + 3000) earlierNonHotOpenedAfter++; }
    }
    long sellerExists = 0; for (int i = 0; i < ns; i++) if (personIds.contains(sellers[i])) sellerExists++;

    out("events", events); out("persons", persons); out("auctions", auctions); out("bids", bids);
    out("perturb_class_present", redirect != null ? 1 : 0);
    outf("early_fraction", (double) early / events); out("early_max_shift_ms", maxShift);
    outf("late_in_split_fraction", (double) late / events); out("late_in_split_max_ms", maxLate); out("late_in_split_over_4s", lateOver4s);
    out("person_id_repeats", pRepeat); out("auction_id_repeats", aRepeat);
    outf("person_id_density", (double) personIds.size() / (pMax - pMin + 1)); outf("auction_id_density", (double) auctionInfo.size() / (aMax - aMin + 1));
    out("person_id_min", pMin); out("person_id_max", pMax); out("auction_id_min", aMin); out("auction_id_max", aMax);
    outf("auction_consecutive_plus1_in_split", (double) consecPlus1 / consec); outf("auction_consecutive_increasing_in_split", (double) consecInc / consec);
    outf("auction_arrival_order_decreasing", (double) arrivalDec / arrivalPairs);
    outf("bids_redirect_long_tail", (double) redirects[1] / bids); outf("bids_redirect_evergreen", (double) redirects[2] / bids);
    outf("bids_auction_exists", (double) auctionExists / bids); outf("bids_bidder_exists", (double) bidderExists / bids);
    outf("bids_both_exist", (double) bothExist / bids); outf("auctions_seller_exists", (double) sellerExists / ns);
    outf("bids_auction_in_other_split", (double) otherSplit / bids);
    outf("bids_earlier_nonhot_auction", (double) earlierNonHot / bids);

    out("bids_earlier_nonhot_auction_opened_over_3s_after_bid", earlierNonHotOpenedAfter);
    outf("bids_top10_auctions_share", (double) topA / bids); outf("bids_top10_bidders_share", (double) topB / bids);
    out("bids_top10_auctions_opened_over_3s_after_bid", topABidsOpenedAfter);
    outf("bids_before_auction_opens", (double) beforeOpen / bids);
    outf("bids_after_expiry_plus_1s", (double) afterExp1s / bids); outf("bids_after_expiry_plus_60s", (double) afterExp60s / bids);
    outf("bids_after_expiry_plus_1s_of_events", (double) afterExp1s / events); outf("bids_after_expiry_plus_60s_of_events", (double) afterExp60s / events);
    System.out.println("top10_auctions\t" + top(byAuction, 10));
    System.out.println("top10_bidders\t" + top(byBidder, 10));
    System.out.println("digest_full\t" + hex(full.digest()));
    System.out.println("digest_deterministic_part\t" + hex(det.digest()));
  }

  static LinkedHashMap<Long, Integer> top(Map<Long, Integer> m, int k) {
    LinkedHashMap<Long, Integer> r = new LinkedHashMap<>();
    m.entrySet().stream().sorted((x, y) -> y.getValue() != x.getValue().intValue() ? y.getValue() - x.getValue() : Long.compare(x.getKey(), y.getKey()))
        .limit(k).forEach(en -> r.put(en.getKey(), en.getValue()));
    return r;
  }
  static void out(String k, long v) { System.out.println(k + "\t" + v); }
  static void outf(String k, double v) { System.out.println(k + "\t" + String.format("%.6f", v)); }
  static String hex(byte[] b) { StringBuilder s = new StringBuilder(); for (int i = 0; i < 8; i++) s.append(String.format("%02x", b[i])); return s.toString(); }
}
