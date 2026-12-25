package exp2.readall;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;

public final class ReadAllBench {
    static final class OldReader {
        private final LogicalType[] types;
        private final OldReader[] nested;

        OldReader(RowType type) {
            int n = type.getFieldCount();
            types = new LogicalType[n];
            nested = new OldReader[n];
            for (int i = 0; i < n; i++) {
                types[i] = type.getTypeAt(i);
                if (types[i] instanceof RowType) {
                    nested[i] = new OldReader((RowType) types[i]);
                }
            }
        }

        public long read(RowData row) {
            long h = row.getRowKind().ordinal();
            for (int i = 0; i < types.length; i++) {
                if (row.isNullAt(i)) {
                    h = h * 31 + 7;
                    continue;
                }
                LogicalType t = types[i];
                switch (t.getTypeRoot()) {
                    case BOOLEAN: h = h * 31 + (row.getBoolean(i) ? 1 : 0); break;
                    case TINYINT: h = h * 31 + row.getByte(i); break;
                    case SMALLINT: h = h * 31 + row.getShort(i); break;
                    case INTEGER: case DATE: case TIME_WITHOUT_TIME_ZONE: h = h * 31 + row.getInt(i); break;
                    case BIGINT: case INTERVAL_DAY_TIME: h = h * 31 + row.getLong(i); break;
                    case FLOAT: h = h * 31 + Float.floatToIntBits(row.getFloat(i)); break;
                    case DOUBLE: h = h * 31 + Double.doubleToLongBits(row.getDouble(i)); break;
                    case CHAR: case VARCHAR: {
                        StringData s = row.getString(i);
                        byte[] b = s.toBytes();
                        h = h * 31 + b.length + (b.length > 0 ? b[0] + b[b.length - 1] : 0);
                        break;
                    }
                    case BINARY: case VARBINARY: h = h * 31 + row.getBinary(i).length; break;
                    case DECIMAL: {
                        org.apache.flink.table.types.logical.DecimalType d = (org.apache.flink.table.types.logical.DecimalType) t;
                        DecimalData v = row.getDecimal(i, d.getPrecision(), d.getScale());
                        h = h * 31 + v.toUnscaledLong();
                        break;
                    }
                    case TIMESTAMP_WITHOUT_TIME_ZONE: case TIMESTAMP_WITH_LOCAL_TIME_ZONE: {
                        int p = t instanceof org.apache.flink.table.types.logical.TimestampType
                            ? ((org.apache.flink.table.types.logical.TimestampType) t).getPrecision()
                            : ((org.apache.flink.table.types.logical.LocalZonedTimestampType) t).getPrecision();
                        TimestampData ts = row.getTimestamp(i, p);
                        h = h * 31 + ts.getMillisecond() + ts.getNanoOfMillisecond();
                        break;
                    }
                    case ROW: h = h * 31 + nested[i].read(row.getRow(i, ((RowType) t).getFieldCount())); break;
                    case ARRAY: { ArrayData a = row.getArray(i); h = h * 31 + a.size(); break; }
                    case MAP: case MULTISET: { MapData m = row.getMap(i); h = h * 31 + m.size(); break; }
                    default: throw new UnsupportedOperationException("readall: type " + t);
                }
            }
            return h;
        }
    }

    static final LogicalType S = new VarCharType(VarCharType.MAX_LENGTH), L = new BigIntType(), T = new TimestampType(3);
    static final Random RND = new Random(3);

    static String str(int n) {
        char[] c = new char[n];
        for (int i = 0; i < n; i++) {
            c[i] = (char) ('a' + RND.nextInt(26));
        }
        return new String(c);
    }

    static final class Shape {
        final String name;
        final RowType type;
        final Object[][] pool;

        Shape(String name, LogicalType[] t, String[] n, int[] strLen) {
            this.name = name;
            this.type = RowType.of(t, n);
            pool = new Object[4096][];
            for (int r = 0; r < pool.length; r++) {
                Object[] v = new Object[t.length];
                for (int i = 0; i < t.length; i++) {
                    v[i] = t[i] instanceof VarCharType ? str(Math.max(1, strLen[i] - 8 + RND.nextInt(17)))
                        : t[i] instanceof TimestampType ? (Object) (1793577600000L + RND.nextInt(40000)) : (Object) (long) RND.nextInt(1 << 24);
                }
                pool[r] = v;
            }
        }

        RowData lazy(int r) {
            Object[] v = pool[r & (pool.length - 1)];
            GenericRowData g = new GenericRowData(v.length);
            for (int i = 0; i < v.length; i++) {
                Object x = v[i];
                g.setField(i, x instanceof String ? StringData.fromString((String) x)
                    : type.getTypeAt(i) instanceof TimestampType ? TimestampData.fromEpochMillis((Long) x) : x);
            }
            return g;
        }
    }

    static final ThreadMXBean MX = ManagementFactory.getThreadMXBean();

    interface Sink {
        void write(RowData r) throws Exception;
    }

    static long sinkhole;

    static double round(Shape s, boolean binary, RowData[] bins, Sink k, int n) throws Exception {
        long t0 = MX.getCurrentThreadCpuTime();
        for (int i = 0; i < n; i++) {
            k.write(binary ? bins[i & (bins.length - 1)] : s.lazy(i));
        }
        return (MX.getCurrentThreadCpuTime() - t0) / (double) n;
    }

    static double median(List<Double> x) {
        Collections.sort(x);
        return x.get(x.size() / 2);
    }

    public static void main(String[] a) throws Exception {
        System.setProperty("readall.checksum.dir", a[0]);
        int n = a.length > 1 ? Integer.parseInt(a[1]) : 2_000_000, rounds = a.length > 2 ? Integer.parseInt(a[2]) : 9;
        Shape[] shapes = {
            new Shape("bid (q0-q2, q18, q19, q21, q22)", new LogicalType[] {L, L, L, S, S, T, S},
                new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra"}, new int[] {0, 0, 0, 10, 70, 0, 70}),
            new Shape("bid x auction (q20, q23)", new LogicalType[] {L, L, L, S, S, T, S, S, S, L, L, T, T, L, L, S},
                new String[] {"auction", "bidder", "price", "channel", "url", "dateTime", "extra", "itemName", "description",
                    "initialBid", "reserve", "ADateTime", "expires", "seller", "category", "AExtra"},
                new int[] {0, 0, 0, 10, 70, 0, 70, 16, 22, 0, 0, 0, 0, 0, 0, 440}),
            new Shape("q16 row", new LogicalType[] {S, S, S, L, L, L, L, L, L, L, L, L, L, L, L},
                new String[] {"channel", "day", "minute", "total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "total_bidders",
                    "rank1_bidders", "rank2_bidders", "rank3_bidders", "total_auctions", "rank1_auctions", "rank2_auctions", "rank3_auctions"},
                new int[] {10, 10, 5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}),
        };

        String only = System.getProperty("only");
        for (int si = 0; si < shapes.length; si++) {
            Shape s = shapes[si];
            for (boolean binary : new boolean[] {false, true}) {
                if (only != null && !only.equals(si + ":" + (binary ? "binary" : "lazy"))) {
                    continue;
                }
                RowData[] bins = new RowData[4096];
                RowDataSerializer ser = new RowDataSerializer(s.type);
                for (int i = 0; i < bins.length; i++) {
                    bins[i] = ser.toBinaryRow(s.lazy(i)).copy();
                }
                OldReader old = new OldReader(s.type);
                ReadAll.RowSink ap = new ReadAll.RowSink(s.type, false), cl = new ReadAll.RowSink(s.type, true);
                SinkWriter<RowData> wa = ap.createWriter(ChecksumTest.ctx("qbench", new JobID(), 0, 1, -1));
                SinkWriter<RowData> wc = cl.createWriter(ChecksumTest.ctx("qbench", new JobID(), 0, 1, -1));

                String[] names = s.type.getFieldNames().toArray(new String[0]);
                ReadAll.UPSERT_KEYS.put("qbench-up", new String[] {names[0]});
                SinkWriter<RowData> wu = ap.createWriter(ChecksumTest.ctx("qbench-up", new JobID(), 0, 1, -1));
                System.setProperty("readall.checksum.full", "true");
                SinkWriter<RowData> wf = ap.createWriter(ChecksumTest.ctx("qbench", new JobID(), 0, 1, -1));
                System.clearProperty("readall.checksum.full");
                String[] vn = {"create only", "previous sink", "append/agent", "changelog/stock", "upsert log/agent",
                    "full mode (untimed runs)", "fast row hash alone"};
                ReadAll.Reader fr = new ReadAll.Reader(s.type, false);
                Sink[] v = {r -> sinkhole += r.getArity(), r -> sinkhole += old.read(r), r -> wa.write(r, null),
                    r -> wc.write(r, null), r -> wu.write(r, null), r -> wf.write(r, null), r -> sinkhole += fr.read(r)};
                List<List<Double>> res = new ArrayList<>();
                for (int i = 0; i < v.length; i++) {
                    res.add(new ArrayList<>());
                }
                for (int w = 0; w < 2; w++) {
                    for (Sink k : v) {
                        round(s, binary, bins, k, n);
                    }
                }
                for (int r = 0; r < rounds; r++) {
                    for (int j = 0; j < v.length; j++) {
                        int i = r % 2 == 0 ? j : v.length - 1 - j;
                        res.get(i).add(round(s, binary, bins, v[i], n));
                    }
                }
                double[] m = new double[v.length];
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < v.length; i++) {
                    List<Double> x = new ArrayList<>(res.get(i));
                    m[i] = median(res.get(i));
                    sb.append(String.format(", \"%s\": [%.1f, %.1f, %.1f]", vn[i], m[i], Collections.min(x), Collections.max(x)));
                }
                double d = Math.max(Math.max(m[2], m[3]), m[4]) - m[1];
                System.out.printf("{\"shape\": \"%s\", \"form\": \"%s\", \"ns_per_row (median, min, max)\": {%s}, \"overhead_ns_per_row_max\": %.1f, "
                        + "\"rounds\": %d, \"rows_per_round\": %d}%n", s.name, binary ? "binary" : "lazy", sb.substring(2), d, rounds, n);
                wa.close();
                wc.close();
                wu.close();
                wf.close();
            }
        }
        System.err.println("sinkhole " + (sinkhole == 42 ? "!" : "."));
    }
}
