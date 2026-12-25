package exp2.readall;

import org.apache.flink.api.connector.sink2.InitContext;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.StatefulSinkWriter;
import org.apache.flink.api.connector.sink2.SupportsWriterState;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.MultisetType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.types.RowKind;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Serializable;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class ReadAll {
    private ReadAll() {}

    static final long M1 = 0x9E3779B97F4A7C15L;
    static final long M2 = 0xC2B2AE3D27D4EB4FL;
    static final long NULL_H = 0x6A09E667F3BCC908L;
    static final long DOUBLE_TAG = 0x3C6EF372FE94F82BL;
    static final long STRING_TAG = 0x510E527FADE682D1L;
    static final long BYTES_TAG = 0x1F83D9ABFB41BD6BL;
    static final long TS_TAG = 0x5BE0CD19137E2179L;
    static final long ROW_TAG = 0x243F6A8885A308D3L;
    static final VarHandle LONGS = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    static long fmix(long h) {
        h ^= h >>> 33;
        h *= 0xFF51AFD7ED558CCDL;
        h ^= h >>> 33;
        h *= 0xC4CEB9FE1A85EC53L;
        h ^= h >>> 33;
        return h;
    }

    static long hashBytes(byte[] b) {
        int n = b.length, i = 0;
        long h1 = M2 ^ n, h2 = M1, h3 = NULL_H, h4 = TS_TAG;
        for (; i + 32 <= n; i += 32) {
            h1 = (h1 ^ (long) LONGS.get(b, i)) * M1;
            h2 = (h2 ^ (long) LONGS.get(b, i + 8)) * M2;
            h3 = (h3 ^ (long) LONGS.get(b, i + 16)) * M1;
            h4 = (h4 ^ (long) LONGS.get(b, i + 24)) * M2;
        }
        for (; i + 8 <= n; i += 8) {
            h1 = Long.rotateLeft((h1 ^ (long) LONGS.get(b, i)) * M1, 23);
        }
        if (i < n) {
            long w;
            if (n >= 8) {
                w = (long) LONGS.get(b, n - 8);
            } else {
                w = 0;
                for (int s = 0; i < n; i++, s += 8) {
                    w |= (b[i] & 0xFFL) << s;
                }
            }
            h2 = (h2 ^ w) * M2;
        }
        return h1 ^ Long.rotateLeft(h2, 16) ^ Long.rotateLeft(h3, 32) ^ Long.rotateLeft(h4, 48);
    }

    static long ends(byte[] b) {
        int n = b.length;
        return n == 0 ? 0 : (long) n << 16 | (b[0] & 0xFF) << 8 | (b[n - 1] & 0xFF);
    }

    static long field(long h, long v) {
        h = (h ^ v) * M1;
        return h ^ (h >>> 29);
    }

    static final int BOOL = 0, INT = 1, LONG = 2, FLOAT = 3, DOUBLE = 4, STRING = 5, BYTES = 6, DECIMAL = 7, TS = 8,
        ROW = 9, ARRAY = 10, MAP = 11, BYTE = 12, SHORT = 13;

    static int code(LogicalType t) {
        switch (t.getTypeRoot()) {
            case BOOLEAN: return BOOL;
            case TINYINT: return BYTE;
            case SMALLINT: return SHORT;
            case INTEGER: case DATE: case TIME_WITHOUT_TIME_ZONE: case INTERVAL_YEAR_MONTH: return INT;
            case BIGINT: case INTERVAL_DAY_TIME: return LONG;
            case FLOAT: return FLOAT;
            case DOUBLE: return DOUBLE;
            case CHAR: case VARCHAR: return STRING;
            case BINARY: case VARBINARY: return BYTES;
            case DECIMAL: return DECIMAL;
            case TIMESTAMP_WITHOUT_TIME_ZONE: case TIMESTAMP_WITH_LOCAL_TIME_ZONE: return TS;
            case ROW: return ROW;
            case ARRAY: return ARRAY;
            case MAP: case MULTISET: return MAP;
            default: throw new UnsupportedOperationException("readall: type " + t);
        }
    }

    static int precision(LogicalType t) {
        return t instanceof TimestampType ? ((TimestampType) t).getPrecision() : ((LocalZonedTimestampType) t).getPrecision();
    }

    static long decimal(BigDecimal d) {
        BigDecimal s = d.stripTrailingZeros();
        if (s.scale() <= 0 && s.precision() - s.scale() <= 18) {
            return s.longValueExact();
        }
        return Double.doubleToLongBits(d.doubleValue()) ^ DOUBLE_TAG;
    }

    static long value(Object o, LogicalType t) {
        if (o == null) {
            return NULL_H;
        }
        switch (code(t)) {
            case BOOL: return ((Boolean) o) ? 1 : 0;
            case BYTE: case SHORT: case INT: case LONG: return ((Number) o).longValue();
            case FLOAT: case DOUBLE: return Double.doubleToLongBits(((Number) o).doubleValue()) ^ DOUBLE_TAG;
            case STRING: return hashBytes(((StringData) o).toBytes()) ^ STRING_TAG;
            case BYTES: return hashBytes((byte[]) o) ^ BYTES_TAG;
            case DECIMAL: return decimal(((DecimalData) o).toBigDecimal());
            case TS: {
                TimestampData ts = (TimestampData) o;
                return (ts.getMillisecond() * 1_000_000L + ts.getNanoOfMillisecond()) ^ TS_TAG;
            }
            case ROW: return new Reader((RowType) t).read((RowData) o);
            case ARRAY: return array((ArrayData) o, ((ArrayType) t).getElementType());
            default: {
                LogicalType kt = t instanceof MapType ? ((MapType) t).getKeyType() : ((MultisetType) t).getElementType();
                LogicalType vt = t instanceof MapType ? ((MapType) t).getValueType() : new org.apache.flink.table.types.logical.IntType();
                return map((MapData) o, kt, vt);
            }
        }
    }

    static long array(ArrayData a, LogicalType et) {
        ArrayData.ElementGetter g = ArrayData.createElementGetter(et);
        long h = M2 ^ a.size();
        for (int i = 0; i < a.size(); i++) {
            h = field(h, value(g.getElementOrNull(a, i), et));
        }
        return fmix(h);
    }

    static long map(MapData m, LogicalType kt, LogicalType vt) {
        ArrayData ks = m.keyArray(), vs = m.valueArray();
        ArrayData.ElementGetter kg = ArrayData.createElementGetter(kt), vg = ArrayData.createElementGetter(vt);
        long h = M1 ^ m.size();
        for (int i = 0; i < m.size(); i++) {
            h += fmix(field(value(kg.getElementOrNull(ks, i), kt) * M2, value(vg.getElementOrNull(vs, i), vt)));
        }
        return fmix(h);
    }

    public static final class Reader implements Serializable {
        private static final long serialVersionUID = 2L;
        private final LogicalType[] types;
        private final int[] codes;
        private final int[] order;
        private final Reader[] nested;
        private final long seed;
        private final long[] mult, xk;
        private final boolean full;
        private final int[] prec;
        final String[] names;

        public Reader(RowType type) {
            this(type, true);
        }

        public Reader(RowType type, boolean full) {
            this.full = full;
            int n = type.getFieldCount();
            types = new LogicalType[n];
            codes = new int[n];
            nested = new Reader[n];
            mult = new long[n];
            xk = new long[n];
            prec = new int[n];
            names = type.getFieldNames().toArray(new String[0]);
            Integer[] o = new Integer[n];
            for (int i = 0; i < n; i++) {
                types[i] = type.getTypeAt(i);
                codes[i] = code(types[i]);
                prec[i] = codes[i] == TS ? precision(types[i]) : 0;
                if (types[i] instanceof RowType) {
                    nested[i] = new Reader((RowType) types[i], full);
                }
                long nh = fmix(hashBytes(names[i].getBytes(StandardCharsets.UTF_8)));
                mult[i] = fmix(nh ^ M1) | 1;
                xk[i] = fmix(nh ^ M2);
                o[i] = i;
            }
            Arrays.sort(o, (a, b) -> names[a].compareTo(names[b]));
            order = new int[n];
            long s = ROW_TAG;
            for (int i = 0; i < n; i++) {
                order[i] = o[i];
                s = field(s, xk[o[i]]);
            }
            seed = s;
        }

        public long read(RowData row) {
            long h = seed;
            int[] c = codes;
            for (int f = 0; f < c.length; f++) {
                long v;
                if (row.isNullAt(f)) {
                    v = NULL_H;
                } else {
                    switch (c[f]) {
                        case LONG: v = row.getLong(f); break;
                        case INT: v = row.getInt(f); break;
                        case STRING: {
                            byte[] b = row.getString(f).toBytes();
                            v = (full ? hashBytes(b) : ends(b)) ^ STRING_TAG;
                            break;
                        }
                        case TS: {
                            TimestampData ts = row.getTimestamp(f, prec[f]);
                            v = (ts.getMillisecond() * 1_000_000L + ts.getNanoOfMillisecond()) ^ TS_TAG;
                            break;
                        }
                        default: v = slow(row, f);
                    }
                }
                h += v * mult[f];
            }
            return fmix(h);
        }

        long read(RowData row, boolean[] mask, long[] key) {
            long k = ROW_TAG;
            for (int f = 0; f < codes.length; f++) {
                if (mask[f]) {
                    long v;
                    if (row.isNullAt(f)) {
                        v = NULL_H;
                    } else if (codes[f] == STRING) {
                        v = hashBytes(row.getString(f).toBytes()) ^ STRING_TAG;
                    } else if (codes[f] == BYTES) {
                        v = hashBytes(row.getBinary(f)) ^ BYTES_TAG;
                    } else if (codes[f] == LONG) {
                        v = row.getLong(f);
                    } else if (codes[f] == INT) {
                        v = row.getInt(f);
                    } else {
                        v = slow(row, f);
                    }
                    k += v * mult[f];
                }
            }
            key[0] = fmix(k);
            return read(row);
        }

        boolean[] mask(int[] fields) {
            boolean[] m = new boolean[codes.length];
            for (int f : fields) {
                m[f] = true;
            }
            return m;
        }

        private long slow(RowData row, int i) {
            switch (codes[i]) {
                case BOOL: return row.getBoolean(i) ? 1 : 0;
                case BYTE: return row.getByte(i);
                case SHORT: return row.getShort(i);
                case FLOAT: return Double.doubleToLongBits(row.getFloat(i)) ^ DOUBLE_TAG;
                case DOUBLE: return Double.doubleToLongBits(row.getDouble(i)) ^ DOUBLE_TAG;
                case TS: {
                    TimestampData ts = row.getTimestamp(i, prec[i]);
                    return (ts.getMillisecond() * 1_000_000L + ts.getNanoOfMillisecond()) ^ TS_TAG;
                }
                case LONG: return row.getLong(i);
                case INT: return row.getInt(i);
                case BYTES: {
                    byte[] b = row.getBinary(i);
                    return (full ? hashBytes(b) : ends(b)) ^ BYTES_TAG;
                }
                case DECIMAL: {
                    DecimalType d = (DecimalType) types[i];
                    return decimal(row.getDecimal(i, d.getPrecision(), d.getScale()).toBigDecimal());
                }
                case ROW: return nested[i].read(row.getRow(i, ((RowType) types[i]).getFieldCount()));
                case ARRAY: return array(row.getArray(i), ((ArrayType) types[i]).getElementType());
                case MAP: {
                    LogicalType t = types[i];
                    LogicalType kt = t instanceof MapType ? ((MapType) t).getKeyType() : ((MultisetType) t).getElementType();
                    LogicalType vt = t instanceof MapType ? ((MapType) t).getValueType() : new org.apache.flink.table.types.logical.IntType();
                    return map(row.getMap(i), kt, vt);
                }
                default: throw new IllegalStateException("readall: code " + codes[i]);
            }
        }
    }

    static final Map<String, String[]> UPSERT_KEYS = new HashMap<>();

    static {
        UPSERT_KEYS.put("q4", new String[] {"category"});
        UPSERT_KEYS.put("q9", new String[] {"id"});
        UPSERT_KEYS.put("q15", new String[] {"day"});
        UPSERT_KEYS.put("q16", new String[] {"channel", "day"});
        UPSERT_KEYS.put("q17", new String[] {"auction", "day"});
        UPSERT_KEYS.put("q18", new String[] {"bidder", "auction"});
        UPSERT_KEYS.put("q19", new String[] {"auction", "rank_number"});
        UPSERT_KEYS.put("t1", new String[] {"pu_zone"});
        UPSERT_KEYS.put("t3", new String[] {"pu_zone", "day"});
    }

    static final String WARMUP = "_warmup";

    static final long MARK = 0x4D41524B4D41524BL;
    static final long HEADER = 0x4845414445524844L;
    static final int REC = 24, HEAD = 24;

    static boolean fullMode() {
        return Boolean.getBoolean("readall.checksum.full") || new File(dir(), "FULL").exists();
    }

    public static final class RowSink implements Sink<RowData>, SupportsWriterState<RowData, long[]> {
        private static final long serialVersionUID = 3L;
        private final RowType type;
        private final boolean changelog;

        public RowSink(RowType type) {
            this(type, false);
        }

        public RowSink(RowType type, boolean changelog) {
            this.type = type;
            this.changelog = changelog;
        }

        @Override
        public Writer createWriter(WriterInitContext context) {
            return new Writer(type, changelog, context, Collections.emptyList());
        }

        @Override
        public StatefulSinkWriter<RowData, long[]> restoreWriter(WriterInitContext context, Collection<long[]> state) {
            return new Writer(type, changelog, context, state);
        }

        @Override
        public SimpleVersionedSerializer<long[]> getWriterStateSerializer() {
            return new StateSerializer();
        }
    }

    static final class StateSerializer implements SimpleVersionedSerializer<long[]> {
        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(long[] s) {
            ByteBuffer b = ByteBuffer.allocate(8 * s.length);
            for (long x : s) {
                b.putLong(x);
            }
            return b.array();
        }

        @Override
        public long[] deserialize(int version, byte[] bytes) {
            ByteBuffer b = ByteBuffer.wrap(bytes);
            long[] s = new long[bytes.length / 8];
            for (int i = 0; i < s.length; i++) {
                s[i] = b.getLong();
            }
            return s;
        }
    }

    static String dir() {
        String d = System.getProperty("readall.checksum.dir");
        if (d == null) {
            d = System.getenv("READALL_CHECKSUM_DIR");
        }
        return d != null ? d : "/tmp/readall-checksums";
    }

    static final class Writer implements StatefulSinkWriter<RowData, long[]> {
        enum Mode { CHANGELOG, APPEND, UPSERT }

        private final Reader fast, full;
        private final Mode mode;
        private final int[] keys;
        private final boolean[] keyMask;
        private final String job, jobId, query, name;
        private final int subtask, parallelism, attempt;
        private final long restoredFrom;
        private final List<String> notes = new ArrayList<>();
        private long rows, hash, observed, fullHash;
        private boolean ended, restoredFull = true;

        private OutputStream log;
        private File logFile;
        private final byte[] buf = new byte[REC << 15];
        private int pos, rec = 16;
        private String sink = "";
        private final long[] key = new long[1];

        Writer(RowType type, boolean changelog, InitContext context, Collection<long[]> restored) {
            this.fast = new Reader(type, false);
            this.full = fullMode() ? new Reader(type, true) : null;
            this.job = context.getJobInfo().getJobName();
            this.jobId = context.getJobInfo().getJobId().toString();
            this.subtask = context.getTaskInfo().getIndexOfThisSubtask();
            this.parallelism = context.getTaskInfo().getNumberOfParallelSubtasks();
            this.attempt = context.getTaskInfo().getAttemptNumber();
            this.restoredFrom = context.getRestoredCheckpointId().orElse(-1L);
            this.query = job.endsWith(WARMUP) ? job.substring(0, job.length() - WARMUP.length()) : job;

            this.sink = String.format("%08x", context.getTaskInfo().getTaskName().hashCode());
            this.name = (job + "-" + jobId + "-" + subtask + "-" + attempt).replaceAll("[^A-Za-z0-9_.-]", "_") + "." + sink;
            for (long[] s : restored) {
                rows += s[0];
                hash += s[1];
                observed += s[2];
                fullHash += s[3];
                restoredFull &= s[4] != 0;
            }
            String[] k = UPSERT_KEYS.get(query);
            int[] idx = null;
            if (!changelog && k != null) {
                idx = new int[k.length];
                for (int i = 0; i < k.length; i++) {
                    idx[i] = Arrays.asList(fast.names).indexOf(k[i]);
                    if (idx[i] < 0) {
                        notes.add("upsert key field " + k[i] + " not in the row type: append semantics");
                        idx = null;
                        break;
                    }
                }
            }
            this.keys = idx;
            this.keyMask = idx == null ? null : fast.mask(idx);
            Mode m = changelog ? Mode.CHANGELOG : idx != null ? Mode.UPSERT : Mode.APPEND;
            if (m == Mode.UPSERT) {
                try {
                    File d = new File(dir());
                    d.mkdirs();
                    logFile = new File(d, name + ".log");
                    log = new FileOutputStream(logFile);
                    rec = full != null ? 24 : 16;
                    LONGS.set(buf, 0, HEADER);
                    LONGS.set(buf, 8, restoredFrom);
                    LONGS.set(buf, 16, (long) rec);
                    pos = HEAD;
                } catch (IOException e) {
                    notes.add("no log: " + e);
                    m = Mode.APPEND;
                }
            }
            this.mode = m;
        }

        @Override
        public void write(RowData row, Context context) throws IOException {
            long h = keyMask == null ? fast.read(row) : fast.read(row, keyMask, key);
            long f = full == null ? 0 : full.read(row);
            observed++;
            switch (mode) {
                case CHANGELOG: {
                    RowKind k = row.getRowKind();
                    if (k == RowKind.INSERT || k == RowKind.UPDATE_AFTER) {
                        rows++;
                        hash += h;
                        fullHash += f;
                    } else {
                        rows--;
                        hash -= h;
                        fullHash -= f;
                    }
                    break;
                }
                case APPEND:
                    rows++;
                    hash += h;
                    fullHash += f;
                    break;
                default:
                    rows++;
                    hash += h;
                    fullHash += f;
                    record(key[0], h, f);
            }
        }

        private void record(long k, long v, long f) throws IOException {
            if (pos + REC > buf.length) {
                log.write(buf, 0, pos);
                pos = 0;
            }
            LONGS.set(buf, pos, k);
            LONGS.set(buf, pos + 8, v);
            if (rec == 24) {
                LONGS.set(buf, pos + 16, f);
            }
            pos += rec;
        }

        @Override
        public List<long[]> snapshotState(long checkpointId) throws IOException {
            if (log != null) {
                record(MARK, checkpointId, 0);
                log.write(buf, 0, pos);
                pos = 0;
            }
            return Collections.singletonList(new long[] {rows, hash, observed, fullHash, full != null && restoredFull ? 1 : 0});
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            if (endOfInput && !ended) {
                ended = true;
                summary(true);
            }
        }

        @Override
        public void close() {
            if (!ended) {
                summary(false);
            }
        }

        private void summary(boolean end) {
            try {
                if (log != null) {
                    log.write(buf, 0, pos);
                    pos = 0;
                    log.close();
                    log = null;
                }
                File d = new File(dir());
                d.mkdirs();
                StringBuilder n = new StringBuilder();
                for (String x : notes) {
                    n.append(n.length() == 0 ? "" : ",").append('"').append(x.replace("\"", "'")).append('"');
                }
                boolean fl = full != null && restoredFull;
                String s = "{\"job\": \"" + job.replace("\"", "'") + "\", \"job_id\": \"" + jobId + "\", \"query\": \"" + query
                    + "\", \"sink\": \"" + sink + "\", \"subtask\": " + subtask + ", \"parallelism\": " + parallelism + ", \"attempt\": " + attempt
                    + ", \"mode\": \"" + mode.name().toLowerCase() + "\", \"restored_from\": " + restoredFrom
                    + ", \"end_of_input\": " + end + ", \"rows\": " + rows + ", \"hash\": \"" + String.format("%016x", hash)
                    + "\", \"full\": " + fl + ", \"full_hash\": \"" + String.format("%016x", fullHash)
                    + "\", \"observed\": " + observed + ", \"log\": " + (logFile == null ? "null" : "\"" + logFile.getName() + "\"")
                    + ", \"notes\": [" + n + "]}\n";
                File tmp = new File(d, name + ".json.tmp");
                Files.write(tmp.toPath(), s.getBytes(StandardCharsets.UTF_8));
                Files.move(tmp.toPath(), new File(d, name + ".json").toPath(), StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException | RuntimeException e) {
                System.err.println("readall: no checksum summary: " + e);
            }
        }
    }
}
