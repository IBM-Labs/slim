package exp2.readall;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class Checksums {
    private Checksums() {}

    static String str(String json, String k) {
        Matcher m = Pattern.compile("\"" + k + "\": (\"([^\"]*)\"|[^,}]+)").matcher(json);
        if (!m.find()) {
            return null;
        }
        return m.group(2) != null ? m.group(2) : m.group(1).trim();
    }

    static final class LongMap {
        long[] k = new long[1 << 16], v = new long[1 << 16], w = new long[1 << 16];
        int size;
        boolean hasZero;
        long zero, zeroW;

        void put(long key, long val, long val2) {
            if (key == 0) {
                if (!hasZero) {
                    size++;
                }
                hasZero = true;
                zero = val;
                zeroW = val2;
                return;
            }
            if (size * 2L >= k.length) {
                grow();
            }
            int m = k.length - 1, i = (int) ReadAll.fmix(key) & m;
            while (k[i] != 0 && k[i] != key) {
                i = (i + 1) & m;
            }
            if (k[i] == 0) {
                size++;
                k[i] = key;
            }
            v[i] = val;
            w[i] = val2;
        }

        void grow() {
            long[] ok = k, ov = v, ow = w;
            k = new long[ok.length * 2];
            v = new long[ok.length * 2];
            w = new long[ok.length * 2];
            boolean z = hasZero;
            size = 0;
            hasZero = false;
            for (int i = 0; i < ok.length; i++) {
                if (ok[i] != 0) {
                    put(ok[i], ov[i], ow[i]);
                }
            }
            hasZero = z;
            size += z ? 1 : 0;
        }

        long[] sums() {
            long s = hasZero ? zero : 0, s2 = hasZero ? zeroW : 0;
            for (int i = 0; i < k.length; i++) {
                if (k[i] != 0) {
                    s += v[i];
                    s2 += w[i];
                }
            }
            return new long[] {s, s2};
        }
    }

    static final class Log {
        final File f;
        final String job, jobId;
        final int subtask, attempt;
        long restored = -1;
        int rec = ReadAll.REC;

        Log(File f, Matcher m) throws IOException {
            this.f = f;
            job = m.group(1);
            jobId = m.group(2);
            subtask = Integer.parseInt(m.group(3));
            attempt = Integer.parseInt(m.group(4));
            try (DataInputStream in = new DataInputStream(new FileInputStream(f))) {
                byte[] r = new byte[ReadAll.HEAD];
                in.readFully(r);
                if ((long) ReadAll.LONGS.get(r, 0) == ReadAll.HEADER) {
                    restored = (long) ReadAll.LONGS.get(r, 8);
                    rec = (int) (long) ReadAll.LONGS.get(r, 16);
                }
            } catch (EOFException e) {

            }
        }
    }

    static final Pattern LOG = Pattern.compile("(.*)-([0-9a-f]{32})-(\\d+)-(\\d+)(?:\\.[0-9a-f]{8})?\\.log");

    static boolean apply(Log l, LongMap m, long upTo, long[] n) throws IOException {
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(l.f), 1 << 20))) {
            try {
                in.readFully(new byte[ReadAll.HEAD]);
            } catch (EOFException e) {
                return upTo < 0;
            }
            byte[] r = new byte[l.rec];
            while (true) {
                try {
                    in.readFully(r);
                } catch (EOFException e) {
                    return upTo < 0;
                }
                long k = (long) ReadAll.LONGS.get(r, 0), v = (long) ReadAll.LONGS.get(r, 8), w = l.rec == 24 ? (long) ReadAll.LONGS.get(r, 16) : 0;
                if (k == ReadAll.MARK) {
                    if (v == upTo) {
                        return true;
                    }
                    continue;
                }
                m.put(k, v, w);
                n[0]++;
            }
        }
    }

    static String json(List<String> notes) {
        StringBuilder nb = new StringBuilder();
        for (String x : notes) {
            nb.append(nb.length() == 0 ? "" : ", ").append('"').append(x.replace("\"", "'")).append('"');
        }
        return "[" + nb + "]";
    }

    public static void main(String[] a) throws IOException {
        if (a.length != 4 || !a[0].equals("combine")) {
            System.err.println("usage: Checksums combine DIR QUERY OUT.json");
            System.exit(2);
        }
        File dir = new File(a[1]);
        String q = a[2];
        Map<String, List<String>> jobs = new TreeMap<>();
        File[] fs = dir.listFiles((d, n) -> n.endsWith(".json"));
        for (File f : fs == null ? new File[0] : fs) {
            String s = new String(Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8);
            if (q.equals(str(s, "job"))) {
                jobs.computeIfAbsent(str(s, "job_id"), x -> new ArrayList<>()).add(s);
            }
        }
        List<String> notes = new ArrayList<>();
        String out;

        List<String> m = null;
        String mid = null;
        for (Map.Entry<String, List<String>> j : jobs.entrySet()) {
            if (j.getValue().stream().anyMatch(s -> "true".equals(str(s, "end_of_input")))) {
                if (m != null) {
                    notes.add("more than one measured job reached its end; the first is used");
                } else {
                    m = j.getValue();
                    mid = j.getKey();
                }
            }
        }
        if (m == null) {
            out = "{\"query\": \"" + q + "\", \"complete\": false, \"notes\": [\"no measured job reached the end of its input\"]}";
        } else {

            Map<String, String> last = new TreeMap<>();
            java.util.Set<String> sinks = new java.util.TreeSet<>();
            for (String s : m) {
                String sk = str(s, "sink") == null ? "" : str(s, "sink");
                sinks.add(sk);
                String st = sk + "/" + Integer.parseInt(str(s, "subtask"));
                if (!last.containsKey(st) || Integer.parseInt(str(last.get(st), "attempt")) < Integer.parseInt(str(s, "attempt"))) {
                    last.put(st, s);
                }
            }
            int par = Integer.parseInt(str(m.get(0), "parallelism"));
            if (sinks.size() > 1) {
                notes.add(sinks.size() + " readall writers, summed");
            }
            boolean complete = last.size() == par * sinks.size() && last.values().stream().allMatch(s -> "true".equals(str(s, "end_of_input")));
            if (!complete) {
                notes.add(last.size() + " of " + par * sinks.size() + " writer subtasks, not all at the end of their input");
            }
            String mode = str(m.get(0), "mode");
            long restored = Long.parseLong(str(m.get(0), "restored_from"));
            long rows = 0, hash = 0, observed = 0, fullHash = 0;
            boolean full = true;
            for (String s : last.values()) {
                observed += Long.parseLong(str(s, "observed"));
                rows += Long.parseLong(str(s, "rows"));
                hash += Long.parseUnsignedLong(str(s, "hash"), 16);
                fullHash += Long.parseUnsignedLong(str(s, "full_hash"), 16);
                full &= "true".equals(str(s, "full"));
            }
            if ("upsert".equals(mode)) {

                Map<Integer, TreeMap<Integer, Log>> meas = new TreeMap<>(), warm = new TreeMap<>();
                String wid = null;
                File[] ls = dir.listFiles((d, n) -> n.endsWith(".log"));
                for (File f : ls == null ? new File[0] : ls) {
                    Matcher x = LOG.matcher(f.getName());
                    if (!x.matches()) {
                        continue;
                    }
                    Log l = new Log(f, x);
                    if (l.job.equals(q) && l.jobId.equals(mid)) {
                        meas.computeIfAbsent(l.subtask, y -> new TreeMap<>()).put(l.attempt, l);
                    } else if (l.job.equals(q + ReadAll.WARMUP)) {
                        if (wid != null && !wid.equals(l.jobId)) {
                            notes.add("more than one warm-up job's logs");
                        }
                        wid = l.jobId;
                        warm.computeIfAbsent(l.subtask, y -> new TreeMap<>()).put(l.attempt, l);
                    }
                }
                LongMap map = new LongMap();
                long[] n = {0};
                for (int st = 0; st < par; st++) {
                    TreeMap<Integer, Log> ms = meas.getOrDefault(st, new TreeMap<>());
                    if (ms.isEmpty()) {
                        notes.add("subtask " + st + ": no log");
                        complete = false;
                        continue;
                    }
                    long c0 = ms.firstEntry().getValue().restored;
                    List<Log> chain = new ArrayList<>();
                    if (c0 >= 0) {
                        TreeMap<Integer, Log> ws = warm.getOrDefault(st, new TreeMap<>());
                        if (ws.isEmpty()) {
                            notes.add("subtask " + st + ": restored from checkpoint " + c0 + " but no warm-up log");
                            complete = false;
                        }
                        chain.addAll(ws.values());
                    }
                    chain.addAll(ms.values());
                    for (int i = 0; i < chain.size(); i++) {
                        Log l = chain.get(i);
                        long cut = i + 1 < chain.size() ? chain.get(i + 1).restored : -1;
                        if (i + 1 < chain.size() && cut < 0) {
                            notes.add(l.f.getName() + ": its successor did not restore from a checkpoint");
                            complete = false;
                            continue;
                        }
                        if (!apply(l, map, cut, n)) {
                            notes.add(l.f.getName() + ": no mark of checkpoint " + cut);
                            complete = false;
                        }
                    }
                }
                rows = map.size;
                long[] sm = map.sums();
                hash = sm[0];
                fullHash = sm[1];
                notes.add(n[0] + " logged rows applied");
            }
            out = "{\"query\": \"" + q + "\", \"mode\": \"" + mode + "\", \"rows\": " + rows + ", \"hash\": \""
                + String.format("%016x", hash) + "\", \"full_hash\": " + (full ? "\"" + String.format("%016x", fullHash) + "\"" : "null")
                + ", \"complete\": " + complete + ", \"subtasks\": " + last.size() + ", \"restored_from\": " + restored
                + ", \"observed\": " + observed + ", \"notes\": " + json(notes) + "}";
        }
        Files.write(new File(a[3]).toPath(), (out + "\n").getBytes(StandardCharsets.UTF_8));
        System.out.println(out);
    }
}
