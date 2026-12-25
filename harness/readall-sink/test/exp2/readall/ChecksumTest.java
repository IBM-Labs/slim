package exp2.readall;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobInfoImpl;
import org.apache.flink.api.common.TaskInfoImpl;
import org.apache.flink.api.connector.sink2.StatefulSinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;

import java.io.File;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import java.util.Random;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class ChecksumTest {
    static int fails;
    static File base;
    static int dirs;

    static void expect(boolean c, String what) {
        System.out.println((c ? "  ok   " : "  FAIL ") + what);
        if (!c) {
            fails++;
        }
    }

    static WriterInitContext ctx(String job, JobID id, int subtask, int par, long restored) {
        JobInfoImpl ji = new JobInfoImpl(id, job);
        TaskInfoImpl ti = new TaskInfoImpl("readall", 128, subtask, par, 0);
        return (WriterInitContext) Proxy.newProxyInstance(ChecksumTest.class.getClassLoader(), new Class<?>[] {WriterInitContext.class},
            (p, m, a) -> {
                switch (m.getName()) {
                    case "getJobInfo": return ji;
                    case "getTaskInfo": return ti;
                    case "getRestoredCheckpointId": return restored < 0 ? OptionalLong.empty() : OptionalLong.of(restored);
                    default: throw new UnsupportedOperationException(m.getName());
                }
            });
    }

    static final RowType BID = RowType.of(new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new VarCharType(VarCharType.MAX_LENGTH),
        new VarCharType(VarCharType.MAX_LENGTH), new TimestampType(3), new VarCharType(VarCharType.MAX_LENGTH)},
        new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra"});
    static final RowType Q16 = RowType.of(new LogicalType[] {new VarCharType(VarCharType.MAX_LENGTH), new VarCharType(VarCharType.MAX_LENGTH), new BigIntType()},
        new String[] {"channel", "day", "total_bids"});

    static GenericRowData bid(long a, long b, long p, String ch, String url, long t, String extra) {
        return GenericRowData.of(a, b, p, StringData.fromString(ch), StringData.fromString(url), TimestampData.fromEpochMillis(t),
            extra == null ? null : StringData.fromString(extra));
    }

    static GenericRowData q16(String ch, String day, long n, RowKind k) {
        GenericRowData r = GenericRowData.of(StringData.fromString(ch), StringData.fromString(day), n);
        r.setRowKind(k);
        return r;
    }

    static String newDir() {
        File d = new File(base, "d" + (dirs++));
        d.mkdirs();
        System.setProperty("readall.checksum.dir", d.getPath());
        return d.getPath();
    }

    static String get(String json, String k) {
        Matcher m = Pattern.compile("\"" + k + "\": (\"([^\"]*)\"|[^,}]+)").matcher(json);
        return m.find() ? (m.group(2) != null ? m.group(2) : m.group(1).trim()) : null;
    }

    static String run(RowType t, boolean changelog, String job, List<? extends RowData> rows) throws Exception {
        String d = newDir();
        ReadAll.RowSink s = new ReadAll.RowSink(t, changelog);
        StatefulSinkWriter<RowData, long[]> w = s.restoreWriter(ctx(job, new JobID(), 0, 1, -1), Collections.emptyList());
        for (RowData r : rows) {
            w.write(r, null);
        }
        w.flush(true);
        w.close();
        return combine(d, job);
    }

    static String combine(String d, String q) throws Exception {
        File o = new File(d, "out.json");
        Checksums.main(new String[] {"combine", d, q, o.getPath()});
        String j = new String(Files.readAllBytes(o.toPath()));
        return get(j, "rows") + "/" + get(j, "hash") + "/" + get(j, "full_hash") + (j.contains("\"complete\": true") ? "" : " INCOMPLETE");
    }

    static final boolean FULL = Boolean.getBoolean("readall.checksum.full");

    public static void main(String[] a) throws Exception {
        System.out.println("full mode: " + FULL);
        base = new File(a[0]);
        base.mkdirs();
        Random rnd = new Random(7);
        List<GenericRowData> rows = new ArrayList<>();
        for (int i = 0; i < 2000; i++) {
            rows.add(bid(1000 + rnd.nextInt(50), 2000 + i, rnd.nextInt(1 << 20), "channel-" + rnd.nextInt(5),
                "https://www.nexmark.com/a/b/item.htm?query=" + rnd.nextInt(100), 1793577600000L + i, i % 7 == 0 ? null : "x" + i));
        }
        rows.add(rows.get(3));

        System.out.println("1. order independence (append)");
        String h1 = run(BID, false, "q0", rows);
        List<GenericRowData> sh = new ArrayList<>(rows);
        Collections.shuffle(sh, new Random(1));
        String h2 = run(BID, false, "q0", sh);
        expect(h1.equals(h2) && h1.startsWith("2001/") && h1.endsWith(FULL ? "" : "/null"), "shuffled rows: same count and hash " + h1 + " / " + h2);
        List<GenericRowData> less = new ArrayList<>(rows.subList(0, rows.size() - 1));
        expect(!run(BID, false, "q0", less).equals(h1), "one duplicate row less: different (multiset semantics)");

        System.out.println("2. sensitivity and representation");
        ReadAll.Reader r = new ReadAll.Reader(BID);
        GenericRowData x = bid(1, 2, 3, "c", "https://www.nexmark.com/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 5, "e");
        GenericRowData y = bid(1, 2, 3, "c", "https://www.nexmark.com/aaaaaaaaaaaaaaaaaaaaaabaaaaaaaaaaaaaaaaaaaaaaaa", 5, "e");
        expect(r.read(x) != r.read(y), "one byte in the middle of a string changes the row hash");
        expect(r.read(x) != r.read(bid(1, 2, 4, "c", "https://www.nexmark.com/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 5, "e")),
            "a different number changes it");
        RowData bin = new RowDataSerializer(BID).toBinaryRow(x).copy();
        expect(r.read(x) == r.read(bin), "a lazy row (StringData.fromString) and its binary form hash alike");
        RowType perm = RowType.of(new LogicalType[] {new VarCharType(VarCharType.MAX_LENGTH), new IntType(), new BigIntType(), new BigIntType(),
            new VarCharType(VarCharType.MAX_LENGTH), new TimestampType(3), new VarCharType(VarCharType.MAX_LENGTH)},
            new String[] {"extra", "price", "bidder", "auction", "url", "dateTime", "channel"});
        GenericRowData xp = GenericRowData.of(StringData.fromString("e"), 3, 2L, 1L,
            StringData.fromString("https://www.nexmark.com/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), TimestampData.fromEpochMillis(5), StringData.fromString("c"));
        expect(r.read(x) == new ReadAll.Reader(perm).read(xp), "the same row with fields in another order and price as INT: same hash");
        expect(r.read(x) != r.read(bid(1, 2, 3, "c", "https://www.nexmark.com/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 5, null)),
            "a null differs from a value");
        ReadAll.Reader fr = new ReadAll.Reader(BID, false);
        expect(fr.read(x) == fr.read(y), "fast hash: a byte inside a string does not count (strings by length, first and last byte)");
        expect(fr.read(x) != fr.read(bid(1, 2, 3, "c", "https://www.nexmark.com/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab", 5, "e"))
            && fr.read(x) != fr.read(bid(1, 2, 3, "c", "https://www.nexmark.com/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 5, "e"))
            && fr.read(x) != fr.read(bid(1, 2, 4, "c", "https://www.nexmark.com/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 5, "e")),
            "fast hash: the last byte, the length and every number count");
        expect(fr.read(x) == fr.read(bin) && fr.read(x) == new ReadAll.Reader(perm, false).read(xp), "fast hash: binary form, field order, INT/BIGINT as the full one");

        System.out.println("3. changelog semantics (stock SQL's table sink)");
        List<RowData> cl = List.of(q16("a", "d1", 1, RowKind.INSERT), q16("b", "d1", 1, RowKind.INSERT),
            q16("a", "d1", 1, RowKind.UPDATE_BEFORE), q16("a", "d1", 2, RowKind.UPDATE_AFTER),
            q16("c", "d1", 1, RowKind.INSERT), q16("c", "d1", 1, RowKind.DELETE));
        String fin = run(Q16, false, "q0", List.of(q16("b", "d1", 1, RowKind.INSERT), q16("a", "d1", 2, RowKind.INSERT)));
        expect(run(Q16, true, "q16", cl).equals(fin), "+I a1, +I b1, -U a1, +U a2, +I c1, -D c1 = the final table {a2, b1}: " + fin);

        System.out.println("4. upsert semantics (agent jobs of upsert queries: the last row per key, row kind ignored)");
        List<RowData> up = List.of(q16("a", "d1", 1, RowKind.INSERT), q16("b", "d1", 1, RowKind.INSERT), q16("a", "d1", 2, RowKind.INSERT),
            q16("a", "d2", 5, RowKind.INSERT), q16("b", "d1", 3, RowKind.UPDATE_AFTER));
        String upf = run(Q16, false, "q0", List.of(q16("a", "d1", 2, RowKind.INSERT), q16("a", "d2", 5, RowKind.INSERT), q16("b", "d1", 3, RowKind.INSERT)));
        expect(run(Q16, false, "q16", up).equals(upf), "a1 b1 a2 (a,d2)5 b3 -> {a2, (a,d2)5, b3}: " + upf);
        List<RowData> up2 = List.of(up.get(1), up.get(3), up.get(0), up.get(4), up.get(2));
        expect(run(Q16, false, "q16", up2).equals(upf), "other interleaving of the keys (each key's order kept): same");
        List<RowData> close = List.of(q16("c10", "d1", 1, RowKind.INSERT), q16("c20", "d1", 2, RowKind.INSERT));
        expect(run(Q16, false, "q16", close).startsWith("2/"), "keys that differ only inside a string are two keys (the key hash is exact in fast mode too)");

        System.out.println("5. exactly once across checkpoint, cancel and restore (V2 procedure), 2 subtasks");
        for (String mode : new String[] {"append", "changelog", "upsert"}) {
            boolean chg = mode.equals("changelog");
            String q = mode.equals("upsert") ? "q16" : "qx";
            RowType t = Q16;
            List<RowData> all = new ArrayList<>();
            for (int i = 0; i < 400; i++) {
                all.add(q16("ch" + (i % 7), "d" + (i % 3), i, RowKind.INSERT));
            }
            String d = newDir();
            JobID wj = new JobID(), mj = new JobID();
            ReadAll.RowSink s = new ReadAll.RowSink(t, chg);
            List<StatefulSinkWriter<RowData, long[]>> warm = new ArrayList<>();
            for (int st = 0; st < 2; st++) {
                warm.add(s.restoreWriter(ctx(q + "_warmup", wj, st, 2, -1), Collections.emptyList()));
            }

            List<List<long[]>> snap = new ArrayList<>();
            for (int i = 0; i < 300; i++) {
                RowData row = all.get(i);
                warm.get((i % 7) % 2).write(row, null);
                if (i == 99) {
                    for (StatefulSinkWriter<RowData, long[]> w : warm) {
                        w.snapshotState(1);
                    }
                }
                if (i == 199) {
                    snap.clear();
                    for (StatefulSinkWriter<RowData, long[]> w : warm) {
                        snap.add(w.snapshotState(2));
                    }
                }
            }
            for (StatefulSinkWriter<RowData, long[]> w : warm) {
                w.close();
            }
            List<StatefulSinkWriter<RowData, long[]>> meas = new ArrayList<>();
            for (int st = 0; st < 2; st++) {
                Collection<long[]> state = snap.get(st);
                meas.add(s.restoreWriter(ctx(q, mj, st, 2, 2), state));
            }
            for (int i = 200; i < 400; i++) {
                meas.get((i % 7) % 2).write(all.get(i), null);
                if (i == 320) {
                    for (StatefulSinkWriter<RowData, long[]> w : meas) {
                        w.snapshotState(3);
                    }
                }
            }
            for (StatefulSinkWriter<RowData, long[]> w : meas) {
                w.flush(true);
                w.close();
            }
            String got = combine(d, q);
            List<RowData> expectRows = all;
            if (mode.equals("upsert")) {
                java.util.LinkedHashMap<String, RowData> last = new java.util.LinkedHashMap<>();
                for (RowData row : all) {
                    last.put(row.getString(0) + "|" + row.getString(1), row);
                }
                expectRows = new ArrayList<>(last.values());
            }
            String want = run(t, false, "qx", expectRows);
            expect(got.equals(want), mode + ": rows 0-399 once (not 200-299 twice): " + got + " = " + want);
        }

        System.out.println("CHECKSUM-TEST " + (fails == 0 ? "PASS" : "FAIL (" + fails + ")"));
        System.exit(fails == 0 ? 0 : 1);
    }
}
