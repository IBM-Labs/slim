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
 * Nexmark q21 (see q21.sql). One stateless operator, chained to the source: drop non-bids, decide
 * the channel case and scan the URL for {@code channel_id=} by hand (exactly Java's
 * {@code Matcher.find} on {@code (&|^)channel_id=([^&]*)}, group 2), and emit the projected row.
 * No state, no invariants (Stages 2-4 are empty), so no guards.
 */
public final class Q21Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"auction", "bidder", "price", "channel", "channel_id"},
        new LogicalType[] {new BigIntType(), new BigIntType(), new BigIntType(), Plumbing.varchar(), Plumbing.varchar()});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<RowData> rows = events.flatMap(new Calc()).returns(InternalTypeInfo.of(OUT)).name("q21-calc");

        String[] key = {}; // KEY: append-only output, no key (a local, not a static array)
        Plumbing.sink(rows, OUT, key, a);
        env.execute(a.get("job-name"));
    }

    /** filter + CASE/REGEXP_EXTRACT projection over bids. */
    static final class Calc implements FlatMapFunction<RowData, RowData> {
        private static final String KEYWORD = "channel_id=";
        private transient StringData[] ids;

        @Override
        public void flatMap(RowData e, Collector<RowData> out) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            StringData channel = b.isNullAt(Plumbing.B_CHANNEL) ? null : b.getString(Plumbing.B_CHANNEL);
            StringData cid = null;
            if (channel != null) {
                int f = fixed(channel.toString());
                if (f >= 0) {
                    if (ids == null) {
                        ids = new StringData[] {StringData.fromString("0"), StringData.fromString("1"),
                            StringData.fromString("2"), StringData.fromString("3")};
                    }
                    cid = ids[f];
                }
            }
            if (cid == null) {
                if (b.isNullAt(Plumbing.B_URL)) {
                    return;
                }
                String v = extract(b.getString(Plumbing.B_URL).toString());
                if (v == null) {
                    return;
                }
                cid = StringData.fromString(v);
            }
            GenericRowData r = new GenericRowData(5);
            r.setField(0, b.isNullAt(Plumbing.B_AUCTION) ? null : b.getLong(Plumbing.B_AUCTION));
            r.setField(1, b.isNullAt(Plumbing.B_BIDDER) ? null : b.getLong(Plumbing.B_BIDDER));
            r.setField(2, b.isNullAt(Plumbing.B_PRICE) ? null : b.getLong(Plumbing.B_PRICE));
            r.setField(3, channel == null ? null : StringData.fromString(channel.toString()));
            r.setField(4, cid);
            out.collect(r);
        }

        private static String name(int k) {
            switch (k) {
                case 0: return "apple";
                case 1: return "google";
                case 2: return "facebook";
                default: return "baidu";
            }
        }

        /** Index k of lower(s) == name(k), or -1. */
        static int fixed(String s) {
            int n = s.length();
            if (n != 5 && n != 6 && n != 8) {
                return -1;
            }
            for (int k = 0; k < 4; k++) {
                String t = name(k);
                if (t.length() != n) {
                    continue;
                }
                boolean ascii = true, eq = true;
                for (int i = 0; i < n; i++) {
                    char c = s.charAt(i);
                    if (c >= 128) {
                        ascii = false;
                        break;
                    }
                    if (c >= 'A' && c <= 'Z') {
                        c = (char) (c + 32);
                    }
                    if (c != t.charAt(i)) {
                        eq = false;
                        break;
                    }
                }
                if (!ascii) {
                    return slow(s);
                }
                if (eq) {
                    return k;
                }
            }
            return -1;
        }

        private static int slow(String s) {
            String l = s.toLowerCase();
            for (int k = 0; k < 4; k++) {
                if (name(k).equals(l)) {
                    return k;
                }
            }
            return -1;
        }

        /** REGEXP_EXTRACT(url, '(&|^)channel_id=([^&]*)', 2). */
        static String extract(String url) {
            int i = url.indexOf(KEYWORD);
            while (i >= 0) {
                if (i == 0 || url.charAt(i - 1) == '&') {
                    int s = i + KEYWORD.length();
                    int e = url.indexOf('&', s);
                    return e < 0 ? url.substring(s) : url.substring(s, e);
                }
                i = url.indexOf(KEYWORD, i + 1);
            }
            return null;
        }
    }
}
