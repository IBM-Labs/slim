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
 * Nexmark q21 (see q21.sql): one stateless filter + projection over bids, chained to the source.
 * No keyed or owned state, no invariants (stages 2-4 are empty), so no guards: the job is exact on any input.
 */
public final class Q21Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "channel_id"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar()});

    /** The output key: none (append-only). A method, not a static array, which the code scan counts as mutable. */
    static String[] KEY() {
        return new String[0];
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events.flatMap(new FilterProject())
            .returns(InternalTypeInfo.of(OUT)).name("q21");

        Plumbing.sink(rows, OUT, KEY(), a);
        env.execute(a.get("job-name"));
    }

    /** WHERE + CASE of q21, scanning channel and url as Java Strings. */
    static final class FilterProject implements FlatMapFunction<RowData, RowData> {
        private static final String KEYWORD = "channel_id=";

        private transient StringData[] ids;
        // Reused output row: every downstream operator (stamp, sink) consumes it synchronously.
        private transient GenericRowData out;

        @Override
        public void flatMap(RowData e, Collector<RowData> c) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            if (out == null) {
                out = new GenericRowData(5);
                ids = new StringData[4];
                for (int i = 0; i < 4; i++) {
                    ids[i] = StringData.fromString(Integer.toString(i));
                }
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            StringData channel = b.isNullAt(Plumbing.B_CHANNEL) ? null : b.getString(Plumbing.B_CHANNEL);
            int named = channel == null ? -1 : namedChannel(channel);
            StringData id;
            if (named >= 0) {
                id = ids[named];
            } else {
                if (b.isNullAt(Plumbing.B_URL)) {
                    return;
                }
                id = extract(b.getString(Plumbing.B_URL));
                if (id == null) {
                    return;
                }
            }
            out.setField(0, b.isNullAt(Plumbing.B_AUCTION) ? null : b.getLong(Plumbing.B_AUCTION));
            out.setField(1, b.isNullAt(Plumbing.B_BIDDER) ? null : b.getLong(Plumbing.B_BIDDER));
            out.setField(2, b.isNullAt(Plumbing.B_PRICE) ? null : b.getLong(Plumbing.B_PRICE));
            out.setField(3, channel);
            out.setField(4, id);
            c.collect(out);
        }

        /** Index of lower(channel) in apple/google/facebook/baidu, or -1. */
        static int namedChannel(StringData sd) {
            // The sources build strings from Java Strings: toString() returns that object without decoding.
            String s = sd.toString();
            int n = s.length();
            if (n != 5 && n != 6 && n != 8) {
                for (int i = 0; i < n; i++) {
                    if (s.charAt(i) >= 0x80) {
                        return slowNamed(s);
                    }
                }
                return -1;
            }
            for (int k = 0; k < 4; k++) {
                String w = name(k);
                if (w.length() != n) {
                    continue;
                }
                int i = 0;
                while (i < n) {
                    char ch = s.charAt(i);
                    if (ch >= 0x80) {
                        return slowNamed(s);
                    }
                    if (ch >= 'A' && ch <= 'Z') {
                        ch += 32;
                    }
                    if (ch != w.charAt(i)) {
                        break;
                    }
                    i++;
                }
                if (i == n) {
                    return k;
                }
            }
            for (int i = 0; i < n; i++) {
                if (s.charAt(i) >= 0x80) {
                    return slowNamed(s);
                }
            }
            return -1;
        }

        private static String name(int k) {
            switch (k) {
                case 0: return "apple";
                case 1: return "google";
                case 2: return "facebook";
                default: return "baidu";
            }
        }

        /** Non-ASCII channel: lower() as Flink does it (Java toLowerCase; e.g. the Kelvin sign lowers to 'k'). */
        private static int slowNamed(String s) {
            String l = s.toLowerCase();
            for (int k = 0; k < 4; k++) {
                if (l.equals(name(k))) {
                    return k;
                }
            }
            return -1;
        }

        /** REGEXP_EXTRACT(url, '(&|^)channel_id=([^&]*)', 2): first match, group 2; null if none. */
        static StringData extract(StringData sd) {
            String s = sd.toString();
            int p = s.indexOf(KEYWORD);
            while (p >= 0) {
                if (p == 0 || s.charAt(p - 1) == '&') {
                    int start = p + KEYWORD.length();
                    int end = s.indexOf('&', start);
                    return StringData.fromString(end < 0 ? s.substring(start) : s.substring(start, end));
                }
                p = s.indexOf(KEYWORD, p + 1);
            }
            return null;
        }
    }
}
