// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.util.Map;

/**
 * Nexmark q22 (see q22.sql): a stateless projection of bids, chained to the source. Stages 1-4: no stateful
 * operator, no invariant, no state, so no guard; the job is exact on every input, late records included.
 * Output: append-only stream (the multiset of rows is the result), columns as in q22.sql.
 */
public final class Q22Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "dir1", "dir2", "dir3"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar()});

    /** Output key: none (append-only). A method, not an array field, so that no static array is shared. */
    static String[] KEY() {
        return new String[0];
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events.transform("q22-calc", InternalTypeInfo.of(OUT), new Calc());

        Plumbing.sink(rows, OUT, KEY(), a);
        env.execute(a.get("job-name"));
    }

    /** Keeps bids and projects auction, bidder, price, channel, SPLIT_INDEX(url, '/', 3|4|5). */
    static final class Calc extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData> {
        private transient GenericRowData out;
        private transient StreamRecord<RowData> rec;
        private final String[] dirs = new String[3];

        @Override
        public void open() throws Exception {
            super.open();
            out = new GenericRowData(7);
            rec = new StreamRecord<>(out);
        }

        @Override
        public void processElement(StreamRecord<RowData> element) {
            RowData e = element.getValue();
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            out.setField(0, b.isNullAt(Plumbing.B_AUCTION) ? null : b.getLong(Plumbing.B_AUCTION));
            out.setField(1, b.isNullAt(Plumbing.B_BIDDER) ? null : b.getLong(Plumbing.B_BIDDER));
            out.setField(2, b.isNullAt(Plumbing.B_PRICE) ? null : b.getLong(Plumbing.B_PRICE));
            out.setField(3, b.isNullAt(Plumbing.B_CHANNEL) ? null : b.getString(Plumbing.B_CHANNEL));
            dirs[0] = dirs[1] = dirs[2] = null;
            if (!b.isNullAt(Plumbing.B_URL)) {
                split(b.getString(Plumbing.B_URL).toString(), dirs);
            }
            out.setField(4, dirs[0] == null ? null : StringData.fromString(dirs[0]));
            out.setField(5, dirs[1] == null ? null : StringData.fromString(dirs[1]));
            out.setField(6, dirs[2] == null ? null : StringData.fromString(dirs[2]));
            rec.replace(out);
            output.collect(rec);
        }

        /** Tokens 3, 4, 5 of s split on '/', empty tokens kept (Flink's SPLIT_INDEX); null when out of range. */
        static void split(String s, String[] d) {
            int n = s.length();
            if (n == 0) {
                return;
            }
            int start = 0;
            int idx = 0;
            while (idx <= 5) {
                int end = s.indexOf('/', start);
                if (end < 0) {
                    end = n;
                }
                if (idx >= 3) {
                    d[idx - 3] = s.substring(start, end);
                }
                if (end == n) {
                    return;
                }
                start = end + 1;
                idx++;
            }
        }
    }
}
