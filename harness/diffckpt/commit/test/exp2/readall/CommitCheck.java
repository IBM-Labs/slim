package exp2.readall;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;

import java.io.FileWriter;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Random;

public final class CommitCheck {
    static void require(boolean c, String m) {
        if (!c) {
            throw new AssertionError(m);
        }
        System.out.println("ok " + m);
    }

    static long quantile(long[] sorted, double q) {
        return sorted[(int) Math.max(0, Math.min(sorted.length - 1, Math.ceil(q * sorted.length) - 1))];
    }

    public static void main(String[] args) throws Exception {
        String dir = args[0];

        CommitConsumer.Visibility v = new CommitConsumer.Visibility();
        require(v.visible(0, 500) == 500, "no LSO sample yet: visible = receive time");
        v.observe(1000, 10);
        require(!v.observe(1010, 10), "an LSO that did not advance is not kept");
        v.observe(2000, 25);
        require(v.visible(3, 1500) == 1000, "offset 3: the LSO sample at 1000, received later");
        require(v.visible(9, 900) == 900, "offset 9 received at 900, before the sampler saw it: 900");
        require(v.visible(10, 2600) == 2000, "offset 10: the next sample, 2000");
        require(v.visible(24, 2600) == 2000, "offset 24: 2000");
        require(v.visible(25, 2700) == 2700, "offset 25: no sample covers it yet: receive time");

        RowType q20 = RowType.of(new LogicalType[] {new BigIntType(), new TimestampType(3), new TimestampType(3)},
            new String[] {"auction", "bid_dateTime", "auction_dateTime"});
        Properties p = new Properties();
        p.setProperty("mode", "max");
        p.setProperty("fields", "bid_dateTime,auction_dateTime");
        p.setProperty("out", dir + "/max");
        p.setProperty("slice_ms", "1000");
        Random rnd = new Random(7);
        int np = 4;
        long t0 = 1_800_000_000_000L, interval = 1000, ckptDelay = 300;
        long from = t0 + 20_000, to = t0 + 80_000;
        List<Long> exact = new ArrayList<>();
        Latency.Recorder[] rec = new Latency.Recorder[np];
        CommitConsumer.Visibility[] vis = new CommitConsumer.Visibility[np];
        long[] offset = new long[np];
        for (int i = 0; i < np; i++) {
            rec[i] = new Latency.Recorder(p, q20, "q20", "kafka:test", i, 0, null);
            vis[i] = new CommitConsumer.Visibility();
        }
        for (long b = t0 + interval; b < t0 + 100_000; b += interval) {

            List<long[]>[] txn = new List[np];
            for (int i = 0; i < np; i++) {
                txn[i] = new ArrayList<>();
            }
            for (int k = 0; k < 400; k++) {
                long trig = b - interval + 1 + rnd.nextInt((int) interval);
                long other = trig - rnd.nextInt(5000);
                int part = rnd.nextInt(np);
                txn[part].add(rnd.nextBoolean() ? new long[] {trig, other} : new long[] {other, trig});
            }
            for (int i = 0; i < np; i++) {
                long commit = b + ckptDelay + rnd.nextInt(40);
                long sample = commit + 1 + rnd.nextInt(10);
                boolean early = rnd.nextInt(10) == 0;
                long start = offset[i];
                offset[i] += txn[i].size();
                vis[i].observe(sample, offset[i]);
                long recv = early ? commit + 1 : sample + 50;
                for (int k = 0; k < txn[i].size(); k++) {
                    long[] r = txn[i].get(k);
                    long vt = vis[i].visible(start + k, recv + k / 100);
                    long want = Math.min(sample, recv + k / 100);
                    if (vt != want) {
                        throw new AssertionError("visible time " + vt + " != " + want);
                    }
                    GenericRowData row = GenericRowData.of(1L, TimestampData.fromEpochMillis(r[0]), TimestampData.fromEpochMillis(r[1]));
                    rec[i].onRow(row, vt);
                    long slice = vt - Math.floorMod(vt, 1000L);
                    if (slice >= from && slice + 1000 <= to) {
                        exact.add(vt - Math.max(r[0], r[1]));
                    }
                }
            }
        }
        for (Latency.Recorder r : rec) {
            r.close();
        }
        long[] e = exact.stream().mapToLong(Long::longValue).toArray();
        Arrays.sort(e);

        RowType q16 = RowType.of(new LogicalType[] {new VarCharType(20), new VarCharType(10), new VarCharType(5), new BigIntType()},
            new String[] {"channel", "day", "minute", "total_bids"});
        Properties m = new Properties();
        m.setProperty("mode", "minute");
        m.setProperty("key", "channel,day");
        m.setProperty("day", "day");
        m.setProperty("minute", "minute");
        m.setProperty("count", "total_bids");
        m.setProperty("out", dir + "/minute");
        m.setProperty("slice_ms", "1000");
        long rate = 2000, base = t0;
        long ival = 2000, delay = 300;
        DateTimeFormatter day = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC);
        DateTimeFormatter hm = DateTimeFormatter.ofPattern("HH:mm").withZone(ZoneOffset.UTC);
        Latency.Recorder[] mr = new Latency.Recorder[np];
        CommitConsumer.Visibility[] mv = new CommitConsumer.Visibility[np];
        long[] mo = new long[np];
        for (int i = 0; i < np; i++) {
            mr[i] = new Latency.Recorder(m, q16, "q16", "kafka:test", i, 0, null);
            mv[i] = new CommitConsumer.Visibility();
        }
        List<long[]> commits = new ArrayList<>();
        for (long b = base + ival; b < base + 200_000; b += ival) {
            long n = (b - base) * rate / 1000;
            long commit = b + delay;
            commits.add(new long[] {n, commit});
            for (int i = 0; i < np; i++) {
                long cnt = n / np + (i < n % np ? 1 : 0);
                long last = base + (n - 1) * 1000 / rate;
                GenericRowData row = GenericRowData.of(StringData.fromString("ch" + i),
                    StringData.fromString(day.format(Instant.ofEpochMilli(last))),
                    StringData.fromString(hm.format(Instant.ofEpochMilli(last))), cnt);
                mv[i].observe(commit, ++mo[i]);
                mr[i].onRow(row, mv[i].visible(mo[i] - 1, commit + 100));
            }
        }
        for (Latency.Recorder r : mr) {
            r.close();
        }
        long mfrom = base + 30_000, mto = base + 150_000, tail = 20_000;
        List<Long> per = new ArrayList<>();
        int ci = 0;
        for (long i = (mfrom - base) * rate / 1000; i < (mto - tail - base) * rate / 1000; i++) {
            while (commits.get(ci)[0] <= i) {
                ci++;
            }
            per.add(commits.get(ci)[1] - (base + i * 1000 / rate));
        }
        long[] pb = per.stream().mapToLong(Long::longValue).toArray();
        Arrays.sort(pb);
        double mean = Arrays.stream(pb).average().orElse(0);
        try (FileWriter w = new FileWriter(dir + "/expected.json")) {
            w.write("{\"max\": {\"from\": " + from + ", \"to\": " + to + ", \"rows\": " + e.length + ", \"p50\": " + quantile(e, .5)
                + ", \"p99\": " + quantile(e, .99) + "}, \"minute\": {\"rate\": " + rate + ", \"base\": " + base + ", \"from\": " + mfrom
                + ", \"to\": " + mto + ", \"tail\": " + tail + ", \"mean\": " + mean + ", \"p50\": " + quantile(pb, .5)
                + ", \"p99\": " + quantile(pb, .99) + "}}\n");
        }
        System.out.println("q20-like: " + e.length + " rows, exact p50 " + quantile(e, .5) + " ms, p99 " + quantile(e, .99)
            + " ms; q16-like: " + pb.length + " bids, exact mean " + Math.round(mean) + " ms, p50 " + quantile(pb, .5) + " ms");
    }
}
