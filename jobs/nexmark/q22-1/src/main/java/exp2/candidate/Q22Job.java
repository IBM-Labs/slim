// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q22 (see q22.sql): a stateless filter/projection chained to the source. Bids only;
 * dir1..dir3 = SPLIT_INDEX(url, '/', 3..5) computed on the url's Java String.
 */
public final class Q22Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "dir1", "dir2", "dir3"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar()});

    /** Output key (append-only: none). A fresh array per call, so no static mutable field. */
    static String[] key() {
        return new String[0];
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        // No operator keeps a reference to an input record: skip the deep copy between chained operators.
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events.flatMap(new SplitBids())
            .returns(InternalTypeInfo.of(OUT)).name("q22-calc");

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    static final class SplitBids implements FlatMapFunction<RowData, RowData> {
        private transient GenericRowData out;

        @Override
        public void flatMap(RowData e, Collector<RowData> c) {
            if (out == null) {
                out = new GenericRowData(7);
            }
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID || e.isNullAt(Plumbing.BID_ROW)) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            out.setField(0, b.isNullAt(Plumbing.B_AUCTION) ? null : b.getLong(Plumbing.B_AUCTION));
            out.setField(1, b.isNullAt(Plumbing.B_BIDDER) ? null : b.getLong(Plumbing.B_BIDDER));
            out.setField(2, b.isNullAt(Plumbing.B_PRICE) ? null : b.getLong(Plumbing.B_PRICE));
            out.setField(3, b.isNullAt(Plumbing.B_CHANNEL) ? null : b.getString(Plumbing.B_CHANNEL));
            if (b.isNullAt(Plumbing.B_URL)) {
                out.setField(4, null);
                out.setField(5, null);
                out.setField(6, null);
            } else {
                split(b.getString(Plumbing.B_URL));
            }
            c.collect(out);
        }

        /** Tokens 3, 4, 5 of splitByWholeSeparatorPreserveAllTokens(url, "/"); null when absent. */
        private void split(StringData url) {
            // The url's Java String (no UTF-8 encoding); the sinks read the dirs back as Strings too.
            String s = url.toString();
            int n = s.length();
            int found = 0;
            if (n > 0) {
                int beg = 0;
                for (int tok = 0; found < 3; tok++) {
                    int end = s.indexOf('/', beg);
                    if (end < 0) {
                        end = n;
                    }
                    if (tok >= 3) {
                        out.setField(4 + found, StringData.fromString(s.substring(beg, end)));
                        found++;
                    }
                    if (end >= n) {
                        break;
                    }
                    beg = end + 1;
                }
            }
            for (int i = found; i < 3; i++) {
                out.setField(4 + i, null);
            }
        }
    }
}
