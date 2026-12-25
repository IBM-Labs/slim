package exp2.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.function.Consumer;

public final class Oracle {
    private static final ObjectMapper M = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        if (args.length != 4) {
            System.err.println("usage: reference QUERY INPUT OUT.json | check QUERY OUTPUT REF.json");
            System.exit(2);
        }
        String q = args[1];
        if (args[0].equals("dump")) {

            java.io.PrintStream out = new java.io.PrintStream(new java.io.BufferedOutputStream(System.out, 1 << 20), false,
                StandardCharsets.UTF_8);
            readAll(args[2], true, rec -> out.println((rec.key() == null ? "null" : new String(rec.key(), StandardCharsets.UTF_8))
                + "\t" + (rec.value() == null ? "null" : new String(rec.value(), StandardCharsets.UTF_8))));
            out.flush();
            return;
        }
        if (args[0].equals("reference")) {
            Files.writeString(Path.of(args[3]), M.writerWithDefaultPrettyPrinter().writeValueAsString(reference(q, args[2])));
        } else {
            System.exit(check(q, args[2], M.readTree(Path.of(args[3]).toFile())) ? 0 : 1);
        }
    }

    static final class Auction {
        long id, seller, category, initialBid, reserve, dateTime, expires;
        String itemName, description, extra, dateTimeText, expiresText;
    }

    static final class Bid {
        long auction, bidder, price, dateTime;
        String channel, url, extra, dateTimeText;
    }

    static final class Person {
        long id;
        String name, emailAddress, creditCard, city, state, extra;
    }

    static Map<String, Object> reference(String q, String topic) {
        Map<Long, Auction> auctions = new HashMap<>();
        List<Bid> bids = new ArrayList<>();
        Map<Long, Person> persons = new HashMap<>();
        boolean keepBids = !q.equals("q4") && !q.equals("q9");

        Map<Long, Bid> best = new HashMap<>();
        Map<Long, List<Bid>> pendingByAuction = new HashMap<>();
        readAll(topic, false, rec -> {
            JsonNode e = parse(rec.value());
            int type = e.get("event_type").asInt();
            if (type == 0) {
                JsonNode p = e.get("person");
                Person x = new Person();
                x.id = p.get("id").asLong();
                x.name = text(p, "name"); x.emailAddress = text(p, "emailAddress"); x.creditCard = text(p, "creditCard");
                x.city = text(p, "city"); x.state = text(p, "state"); x.extra = text(p, "extra");
                if (q.equals("q23")) {
                    persons.put(x.id, x);
                }
            } else if (type == 1) {
                JsonNode a = e.get("auction");
                Auction x = new Auction();
                x.id = a.get("id").asLong(); x.seller = a.get("seller").asLong(); x.category = a.get("category").asLong();
                x.initialBid = a.get("initialBid").asLong(); x.reserve = a.get("reserve").asLong();
                x.dateTimeText = a.get("dateTime").asText(); x.expiresText = a.get("expires").asText();
                x.dateTime = millis(x.dateTimeText); x.expires = millis(x.expiresText);
                x.itemName = text(a, "itemName"); x.description = text(a, "description"); x.extra = text(a, "extra");
                auctions.put(x.id, x);
            } else {
                JsonNode b = e.get("bid");
                Bid x = new Bid();
                x.auction = b.get("auction").asLong(); x.bidder = b.get("bidder").asLong(); x.price = b.get("price").asLong();
                x.dateTimeText = b.get("dateTime").asText(); x.dateTime = millis(x.dateTimeText);
                x.channel = text(b, "channel"); x.url = text(b, "url"); x.extra = text(b, "extra");
                if (keepBids) {
                    bids.add(x);
                } else {

                    Auction a = auctions.get(x.auction);
                    if (a == null) {
                        pendingByAuction.computeIfAbsent(x.auction, k -> new ArrayList<>()).add(x);
                    } else {
                        fold(best, a, x);
                    }
                }
            }
        });
        for (Map.Entry<Long, List<Bid>> e : pendingByAuction.entrySet()) {
            Auction a = auctions.get(e.getKey());
            if (a != null) {
                for (Bid b : e.getValue()) {
                    fold(best, a, b);
                }
            }
        }
        Map<String, Object> out = new TreeMap<>();
        out.put("query", q);
        out.put("topic", topic);
        switch (q) {
            case "q4" -> {
                Map<Long, long[]> perCat = new TreeMap<>();
                for (Bid b : best.values()) {
                    long cat = auctions.get(b.auction).category;
                    long[] s = perCat.computeIfAbsent(cat, k -> new long[2]);
                    s[0] += b.price;
                    s[1]++;
                }
                Map<String, Long> rows = new TreeMap<>();
                perCat.forEach((cat, s) -> rows.put(String.valueOf(cat), s[0] / s[1]));
                out.put("rows", rows);
            }
            case "q9" -> {

                Map<String, Object> rows = new TreeMap<>();
                for (Bid b : best.values()) {
                    Map<String, Object> r = new TreeMap<>();
                    r.put("price", b.price);
                    r.put("bid_dateTime", b.dateTimeText);
                    r.put("ties", ties.getOrDefault(b.auction, List.of(b.bidder + "|" + b.extra)));
                    rows.put(String.valueOf(b.auction), r);
                }
                out.put("rows", rows);
            }
            case "q23" -> {
                Map<Long, List<Auction>> bySeller = new HashMap<>();
                for (Auction a : auctions.values()) {
                    bySeller.computeIfAbsent(a.seller, k -> new ArrayList<>()).add(a);
                }
                long count = 0;
                long[] h = new long[2];
                for (Bid b : bids) {
                    Person p = persons.get(b.bidder);
                    List<Auction> as = bySeller.get(b.bidder);
                    if (p == null || as == null) {
                        continue;
                    }
                    for (Auction a : as) {
                        count++;
                        mix(h, q23Row(b, p, a));
                    }
                }
                out.put("rows", count);
                out.put("hash", Long.toHexString(h[0]) + Long.toHexString(h[1]));
            }
            case "q16" -> {

                Map<String, long[]> c = new TreeMap<>();
                Map<String, Map<Long, Integer>> bm = new HashMap<>(), am = new HashMap<>();
                Map<String, String> minute = new HashMap<>();
                for (Bid b : bids) {
                    String key = b.channel + "\u0001" + b.dateTimeText.substring(0, 10);
                    long[] v = c.computeIfAbsent(key, k -> new long[12]);
                    int rank = b.price < 10_000 ? 1 : b.price < 1_000_000 ? 2 : 3;
                    v[0]++; v[rank]++;
                    int mask = 1 | (1 << rank);
                    bm.computeIfAbsent(key, k -> new HashMap<>()).merge(b.bidder, mask, (x, y) -> x | y);
                    am.computeIfAbsent(key, k -> new HashMap<>()).merge(b.auction, mask, (x, y) -> x | y);
                    String m = b.dateTimeText.substring(11, 16);
                    minute.merge(key, m, (x, y) -> x.compareTo(y) >= 0 ? x : y);
                }
                Map<String, Object> rows = new TreeMap<>();
                for (Map.Entry<String, long[]> e : c.entrySet()) {
                    long[] v = e.getValue();
                    for (int m : bm.get(e.getKey()).values()) for (int bit = 0; bit < 4; bit++) if ((m & (1 << bit)) != 0) v[4 + bit]++;
                    for (int m : am.get(e.getKey()).values()) for (int bit = 0; bit < 4; bit++) if ((m & (1 << bit)) != 0) v[8 + bit]++;
                    Map<String, Object> r = new TreeMap<>();
                    r.put("minute", minute.get(e.getKey()));
                    for (int i = 0; i < 12; i++) r.put(Q16_COUNTS[i], v[i]);
                    rows.put(e.getKey(), r);
                }
                out.put("rows", rows);
            }
            case "q17" -> {

                Map<String, long[]> c = new TreeMap<>();
                for (Bid b : bids) {
                    String key = b.auction + "\u0001" + b.dateTimeText.substring(0, 10);
                    long[] v = c.computeIfAbsent(key, k -> new long[] {0, 0, 0, 0, Long.MAX_VALUE, Long.MIN_VALUE, 0});
                    int rank = b.price < 10_000 ? 1 : b.price < 1_000_000 ? 2 : 3;
                    v[0]++; v[rank]++;
                    v[4] = Math.min(v[4], b.price); v[5] = Math.max(v[5], b.price); v[6] += b.price;
                }
                Map<String, Object> rows = new TreeMap<>();
                for (Map.Entry<String, long[]> e : c.entrySet()) {
                    long[] v = e.getValue();
                    rows.put(e.getKey(), new long[] {v[0], v[1], v[2], v[3], v[4], v[5], v[6] / v[0], v[6]});
                }
                out.put("rows", rows);
            }
            case "q20" -> {

                long count = 0;
                long[] h = new long[2];
                for (Bid b : bids) {
                    Auction a = auctions.get(b.auction);
                    if (a == null || a.category != 10) {
                        continue;
                    }
                    count++;
                    mix(h, String.join("\u0001", String.valueOf(b.auction), String.valueOf(b.bidder), String.valueOf(b.price),
                        b.channel, b.url, b.dateTimeText, b.extra, a.itemName, a.description, String.valueOf(a.initialBid),
                        String.valueOf(a.reserve), a.dateTimeText, a.expiresText, String.valueOf(a.seller),
                        String.valueOf(a.category), a.extra));
                }
                out.put("rows", count);
                out.put("hash", Long.toHexString(h[0]) + Long.toHexString(h[1]));
            }
            default -> throw new IllegalArgumentException(q);
        }
        return out;
    }

    private static final Map<Long, List<String>> ties = new HashMap<>();

    private static void fold(Map<Long, Bid> best, Auction a, Bid b) {
        if (b.dateTime < a.dateTime || b.dateTime > a.expires) {
            return;
        }
        Bid cur = best.get(a.id);
        int c = cur == null ? 1 : compare(b, cur);
        String tag = b.bidder + "|" + b.extra;
        if (c > 0) {
            best.put(a.id, b);
            ties.put(a.id, new ArrayList<>(List.of(tag)));
        } else if (c == 0) {
            ties.get(a.id).add(tag);
        }
    }

    private static int compare(Bid x, Bid y) {
        if (x.price != y.price) {
            return Long.compare(x.price, y.price);
        }
        return Long.compare(y.dateTime, x.dateTime);
    }

    static String q23Row(Bid b, Person p, Auction a) {
        return String.join("\u0001", String.valueOf(b.bidder), String.valueOf(b.price), b.channel, b.url, b.extra,
            String.valueOf(p.id), p.name, p.emailAddress, p.creditCard, p.city, p.state, p.extra,
            a.itemName, a.description, String.valueOf(a.initialBid), String.valueOf(a.reserve), a.dateTimeText,
            a.expiresText, String.valueOf(a.seller), String.valueOf(a.category), a.extra);
    }

    static final String[] Q16_COUNTS = {"total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "total_bidders",
        "rank1_bidders", "rank2_bidders", "rank3_bidders", "total_auctions", "rank1_auctions", "rank2_auctions",
        "rank3_auctions"};

    static final String[] Q23_COLUMNS = {"bidder", "price", "channel", "url", "bid_extra", "person_id", "name",
        "emailAddress", "creditCard", "city", "state", "person_extra", "itemName", "description", "initialBid",
        "reserve", "auction_dateTime", "expires", "seller", "category", "auction_extra"};

    static void mix(long[] h, String row) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(row.getBytes(StandardCharsets.UTF_8));
            long a = 0, b = 0;
            for (int i = 0; i < 8; i++) {
                a = (a << 8) | (d[i] & 0xff);
                b = (b << 8) | (d[8 + i] & 0xff);
            }
            h[0] += a;
            h[1] += b;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static boolean check(String q, String topic, JsonNode ref) {
        List<String> errors = new ArrayList<>();
        long[] n = {0};
        switch (q) {
            case "q4" -> {
                Map<String, Long> last = new HashMap<>();
                readAll(topic, true, rec -> {
                    n[0]++;
                    JsonNode v = parse(rec.value());
                    last.put(v.get("category").asText(), v.get("final").asLong());
                });
                ref.get("rows").fields().forEachRemaining(e -> {
                    Long got = last.get(e.getKey());
                    if (got == null || got != e.getValue().asLong()) {
                        errors.add("category " + e.getKey() + ": final " + got + ", expected " + e.getValue().asLong());
                    }
                });
                for (String k : last.keySet()) {
                    if (!ref.get("rows").has(k)) {
                        errors.add("category " + k + ": not in the reference");
                    }
                }
            }
            case "q9" -> {
                Map<String, JsonNode> last = new HashMap<>();
                readAll(topic, true, rec -> {
                    n[0]++;
                    JsonNode v = parse(rec.value());
                    last.put(v.get("id").asText(), v);
                });
                JsonNode rows = ref.get("rows");
                rows.fields().forEachRemaining(e -> {
                    JsonNode got = last.get(e.getKey());
                    JsonNode want = e.getValue();
                    if (got == null) {
                        errors.add("auction " + e.getKey() + ": no output");
                        return;
                    }
                    if (got.get("price").asLong() != want.get("price").asLong()
                        || !got.get("bid_dateTime").asText().equals(want.get("bid_dateTime").asText())) {
                        errors.add("auction " + e.getKey() + ": got price " + got.get("price") + " at "
                            + got.get("bid_dateTime") + ", expected " + want.get("price") + " at " + want.get("bid_dateTime"));
                        return;
                    }
                    String tag = got.get("bidder").asLong() + "|" + got.get("bid_extra").asText();
                    boolean ok = false;
                    for (JsonNode t : want.get("ties")) {
                        ok |= t.asText().equals(tag);
                    }
                    if (!ok) {
                        errors.add("auction " + e.getKey() + ": winning bid is not one of the tied candidates");
                    }
                });
                for (String k : last.keySet()) {
                    if (!rows.has(k)) {
                        errors.add("auction " + k + ": not in the reference");
                    }
                }
            }
            case "q23" -> {
                long[] h = new long[2];
                readAll(topic, true, rec -> {
                    n[0]++;
                    JsonNode v = parse(rec.value());
                    String[] f = new String[Q23_COLUMNS.length];
                    for (int i = 0; i < f.length; i++) {
                        JsonNode x = v.get(Q23_COLUMNS[i]);
                        f[i] = x == null || x.isNull() ? "null" : x.asText();
                    }
                    mix(h, String.join("\u0001", f));
                });
                String got = Long.toHexString(h[0]) + Long.toHexString(h[1]);
                if (n[0] != ref.get("rows").asLong()) {
                    errors.add("rows: " + n[0] + ", expected " + ref.get("rows").asLong());
                }
                if (!got.equals(ref.get("hash").asText())) {
                    errors.add("multiset hash differs: " + got + " vs " + ref.get("hash").asText());
                }
            }
            case "q16" -> {
                Map<String, JsonNode> last = new HashMap<>();
                readAll(topic, true, rec -> {
                    n[0]++;
                    JsonNode v = parse(rec.value());
                    last.put(v.get("channel").asText() + "\u0001" + v.get("day").asText(), v);
                });
                JsonNode rows = ref.get("rows");
                rows.fields().forEachRemaining(e -> {
                    JsonNode got = last.get(e.getKey());
                    if (got == null) { errors.add("group " + e.getKey().replace('\u0001', '/') + ": no output"); return; }
                    JsonNode want = e.getValue();
                    if (!got.get("minute").asText().equals(want.get("minute").asText())) {
                        errors.add("group " + e.getKey().replace('\u0001', '/') + ": minute " + got.get("minute") + ", expected " + want.get("minute"));
                    }
                    for (String col : Q16_COUNTS) {
                        if (got.get(col).asLong() != want.get(col).asLong()) {
                            errors.add("group " + e.getKey().replace('\u0001', '/') + ": " + col + " = " + got.get(col) + ", expected " + want.get(col));
                        }
                    }
                });
                for (String k : last.keySet()) if (!rows.has(k)) errors.add("group " + k.replace('\u0001', '/') + ": not in the reference");
            }
            case "q17" -> {
                Map<String, JsonNode> last = new HashMap<>();
                readAll(topic, true, rec -> {
                    n[0]++;
                    JsonNode v = parse(rec.value());
                    last.put(v.get("auction").asText() + "\u0001" + v.get("day").asText(), v);
                });
                JsonNode rows = ref.get("rows");
                String[] cols = {"total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "min_price", "max_price", "avg_price", "sum_price"};
                long[] bad = {0};
                rows.fields().forEachRemaining(e -> {
                    JsonNode got = last.get(e.getKey());
                    if (got == null) { if (bad[0]++ < 20) errors.add("group " + e.getKey().replace('\u0001', '/') + ": no output"); return; }
                    for (int i = 0; i < cols.length; i++) {
                        if (got.get(cols[i]).asLong() != e.getValue().get(i).asLong()) {
                            if (bad[0]++ < 20) errors.add("group " + e.getKey().replace('\u0001', '/') + ": " + cols[i] + " = " + got.get(cols[i]) + ", expected " + e.getValue().get(i));
                            break;
                        }
                    }
                });
                for (String k : last.keySet()) if (!rows.has(k) && bad[0]++ < 20) errors.add("group " + k.replace('\u0001', '/') + ": not in the reference");
                if (bad[0] > 20) errors.add((bad[0] - 20) + " more mismatching groups");
            }
            case "q20" -> {
                long[] h = new long[2];
                String[] cols = {"auction", "bidder", "price", "channel", "url", "bid_dateTime", "bid_extra", "itemName",
                    "description", "initialBid", "reserve", "auction_dateTime", "expires", "seller", "category", "auction_extra"};
                readAll(topic, true, rec -> {
                    n[0]++;
                    JsonNode v = parse(rec.value());
                    String[] f = new String[cols.length];
                    for (int i = 0; i < f.length; i++) {
                        JsonNode x = v.get(cols[i]);
                        f[i] = x == null || x.isNull() ? "null" : x.asText();
                    }
                    mix(h, String.join("\u0001", f));
                });
                String got = Long.toHexString(h[0]) + Long.toHexString(h[1]);
                if (n[0] != ref.get("rows").asLong()) errors.add("rows: " + n[0] + ", expected " + ref.get("rows").asLong());
                if (!got.equals(ref.get("hash").asText())) errors.add("multiset hash differs: " + got + " vs " + ref.get("hash").asText());
            }
            default -> throw new IllegalArgumentException(q);
        }
        System.out.println("committed records: " + n[0]);
        if (errors.isEmpty()) {
            System.out.println("PASS");
            return true;
        }
        System.out.println("FAIL (" + errors.size() + " errors)");
        errors.stream().limit(20).forEach(s -> System.out.println("  " + s));
        return false;
    }

    private static String text(JsonNode n, String f) {
        JsonNode x = n.get(f);
        return x == null || x.isNull() ? "null" : x.asText();
    }

    static long millis(String s) {
        return java.time.LocalDateTime.parse(s.replace(' ', 'T')).toInstant(java.time.ZoneOffset.UTC).toEpochMilli();
    }

    private static JsonNode parse(byte[] v) {
        try {
            return M.readTree(v);
        } catch (IOException e) {
            throw new IllegalArgumentException(e);
        }
    }

    static void readAll(String topic, boolean committed, Consumer<ConsumerRecord<byte[], byte[]>> fn) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, committed ? "read_committed" : "read_uncommitted");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "10000");
        p.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, String.valueOf(64 << 20));
        p.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, String.valueOf(16 << 20));
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(p, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> parts = new ArrayList<>();
            for (PartitionInfo i : c.partitionsFor(topic)) {
                parts.add(new TopicPartition(topic, i.partition()));
            }
            c.assign(parts);
            c.seekToBeginning(parts);
            Map<TopicPartition, Long> end = c.endOffsets(parts);
            Map<TopicPartition, Long> left = new HashMap<>(end);
            left.entrySet().removeIf(e -> e.getValue() == 0);
            while (!left.isEmpty()) {
                ConsumerRecords<byte[], byte[]> batch = c.poll(Duration.ofMillis(500));
                for (ConsumerRecord<byte[], byte[]> r : batch) {
                    if (r.offset() < end.get(new TopicPartition(r.topic(), r.partition()))) {
                        fn.accept(r);
                    }
                }
                for (TopicPartition tp : parts) {
                    if (left.containsKey(tp) && c.position(tp) >= end.get(tp)) {
                        left.remove(tp);
                    }
                }
            }
        }
    }
}
