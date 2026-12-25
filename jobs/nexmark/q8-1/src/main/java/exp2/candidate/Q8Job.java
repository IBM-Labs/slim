// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q8 (see q8.sql) as a pre-filter chained to the source (persons and auctions only, projected to
 * (id, window_start, name)) and one keyed operator {@link Q8Join} holding the Stage-3 summary per
 * (person id = seller, window_start) on the heap (Stage-4 layout), snapshotted through {@link OwnedState}.
 */
public final class Q8Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"id", "name", "stime"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), new TimestampType(3)});

    /** The skeleton's KEY: none (append-only output); a method, so that no static array is mutable. */
    static String[] key() {
        return new String[] {};
    }

    static final long WINDOW = 10_000L;

    /** Projected record: a person (name != null) or an auction (name == null) of seller id, in window ws. */
    public static final class Ev {
        public long id;
        public long ws;
        public String name;

        public Ev() {}
    }

    /**
     * Drops bids, projects persons and auctions to (id, ws, name), and drops an auction whose (seller, ws) this
     * subtask has just sent (a direct-mapped cache; performance only: the has_auction bit is idempotent).
     */
    static final class PreFilter implements FlatMapFunction<RowData, Ev> {
        private static final int CACHE = 1 << 12;
        private transient long[] cSeller;
        private transient long[] cWs;

        @Override
        public void flatMap(RowData r, Collector<Ev> out) {
            int t = r.getInt(Plumbing.EVENT_TYPE);
            if (t == Plumbing.BID) {
                return;
            }
            Ev e = new Ev();
            if (t == Plumbing.PERSON) {
                RowData p = r.getRow(Plumbing.PERSON_ROW, 8);
                e.id = p.getLong(Plumbing.P_ID);
                long ts = p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond();
                e.ws = ts - Math.floorMod(ts, WINDOW);
                e.name = p.getString(Plumbing.P_NAME).toString();
            } else {
                RowData a = r.getRow(Plumbing.AUCTION_ROW, 10);
                long seller = a.getLong(Plumbing.A_SELLER);
                long ts = a.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                long ws = ts - Math.floorMod(ts, WINDOW);
                if (cSeller == null) {
                    cSeller = new long[CACHE];
                    cWs = new long[CACHE];
                    java.util.Arrays.fill(cWs, Long.MIN_VALUE);
                }
                int h = (int) ((seller * 0x9E3779B97F4A7C15L + ws) >>> 52) & (CACHE - 1);
                if (cSeller[h] == seller && cWs[h] == ws) {
                    return;
                }
                cSeller[h] = seller;
                cWs[h] = ws;
                e.id = seller;
                e.ws = ws;
            }
            out.collect(e);
        }
    }

    static final class IdKey implements KeySelector<Ev, Long> {
        @Override
        public Long getKey(Ev e) {
            return e.id;
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<Ev> ev = events.flatMap(new PreFilter()).returns(Types.POJO(Ev.class)).name("prefilter");
        DataStream<RowData> rows = ev.keyBy(new IdKey()).transform("q8-window-join", InternalTypeInfo.of(OUT), new Q8Join());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }
}
