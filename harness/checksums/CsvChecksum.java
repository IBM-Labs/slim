package exp2.readall;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.*;
import org.apache.flink.table.data.*;
import org.apache.flink.table.types.logical.*;

public final class CsvChecksum {
    public static void main(String[] a) throws Exception {
        RowType t = RowType.of(new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), new TimestampType(3),
            new VarCharType(VarCharType.MAX_LENGTH), new VarCharType(VarCharType.MAX_LENGTH), new VarCharType(VarCharType.MAX_LENGTH)},
            new String[] {"auction", "bidder", "price", "dateTime", "extra", "dt", "hm"});
        ReadAll.Reader fast = new ReadAll.Reader(t, false), full = new ReadAll.Reader(t, true);
        long rows = 0, h = 0, fh = 0, files = 0;
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss[.SSS][.SS][.S]");
        for (String dir : a) {
            List<Path> ps;
            try (Stream<Path> s = Files.walk(Paths.get(dir))) {
                ps = s.filter(Files::isRegularFile).filter(p -> !p.getFileName().toString().startsWith(".")
                    && !p.getFileName().toString().startsWith("_")).collect(Collectors.toList());
            }
            for (Path p : ps) {
                String dt = null, hm = null;
                for (Path q : p) {
                    String n = q.toString();
                    if (n.startsWith("dt=")) dt = n.substring(3);
                    if (n.startsWith("hm=")) hm = java.net.URLDecoder.decode(n.substring(3), StandardCharsets.UTF_8);
                }
                files++;
                try (BufferedReader r = Files.newBufferedReader(p, StandardCharsets.UTF_8)) {
                    for (String l; (l = r.readLine()) != null; ) {
                        if (l.isEmpty()) continue;
                        String[] f = split(l);
                        GenericRowData row = new GenericRowData(7);
                        row.setField(0, Long.parseLong(f[0])); row.setField(1, Long.parseLong(f[1])); row.setField(2, Long.parseLong(f[2]));
                        String ts = f[3].replace('T', ' ');
                        row.setField(3, TimestampData.fromLocalDateTime(LocalDateTime.parse(ts, fmt)));
                        row.setField(4, StringData.fromString(f[4])); row.setField(5, StringData.fromString(dt)); row.setField(6, StringData.fromString(hm));
                        rows++; h += fast.read(row); fh += full.read(row);
                    }
                }
            }
        }
        System.out.printf("rows %d hash %016x full_hash %016x files %d%n", rows, h, fh, files);
    }

    static String[] split(String l) {
        List<String> out = new ArrayList<>(); StringBuilder b = new StringBuilder(); boolean q = false;
        for (int i = 0; i < l.length(); i++) {
            char c = l.charAt(i);
            if (q) { if (c == '"') { if (i + 1 < l.length() && l.charAt(i + 1) == '"') { b.append('"'); i++; } else q = false; } else b.append(c); }
            else if (c == '"') q = true; else if (c == ',') { out.add(b.toString()); b.setLength(0); } else b.append(c);
        }
        out.add(b.toString()); return out.toArray(new String[0]);
    }
}
