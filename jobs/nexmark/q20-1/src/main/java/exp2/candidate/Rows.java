// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;

/** Row helpers for the starting implementations. You may change or drop this file. */
public final class Rows {
    private Rows() {}

    /** Detached copy of a (nested) row: the source may reuse its objects. */
    public static GenericRowData copy(RowData r, RowType t) {
        GenericRowData c = new GenericRowData(t.getFieldCount());
        for (int i = 0; i < t.getFieldCount(); i++) {
            Object v = RowData.createFieldGetter(t.getTypeAt(i), i).getFieldOrNull(r);
            if (v instanceof StringData s) {
                v = StringData.fromString(s.toString());
            } else if (v instanceof TimestampData ts) {
                v = TimestampData.fromEpochMillis(ts.getMillisecond(), ts.getNanoOfMillisecond());
            }
            c.setField(i, v);
        }
        return c;
    }

    /** Detached copy of a string (the source may reuse its buffers), null-safe. */
    public static StringData copyString(StringData s) {
        return s == null ? null : StringData.fromString(s.toString());
    }

    /** Field i of r (any type), or null. */
    public static Object get(RowData r, RowType t, int i) {
        return RowData.createFieldGetter(t.getTypeAt(i), i).getFieldOrNull(r);
    }

    public static long millis(RowData r, int i) {
        return r.getTimestamp(i, 3).getMillisecond();
    }
}
