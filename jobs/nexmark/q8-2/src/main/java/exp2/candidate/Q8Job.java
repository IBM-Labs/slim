// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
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
 * Nexmark q8 (see q8.sql). A pre-filter chained to the source drops bids and projects persons to (id, name, time)
 * and auctions to (seller, time); one operator keyed by id holds the open 10 s windows on the heap
 * ({@link Q8Operator}) and emits a row per (id, window) with both a person and an auction when the window fires.
 */
public final class Q8Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"id", "name", "stime"},
        new LogicalType[] {new BigIntType(), Plumbing.varchar(), new TimestampType(3)});

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<Ev> projected = events.flatMap(new Project()).returns(new EvType())
            .name("project");
        DataStream<RowData> rows = projected.keyBy(new ById())
            .transform("window_join", InternalTypeInfo.of(OUT), new Q8Operator());

        Plumbing.sink(rows, OUT, new String[] {}, a); // KEY: none (append-only)
        env.execute(a.get("job-name"));
    }

    static final class ById implements KeySelector<Ev, Long> {
        @Override
        public Long getKey(Ev e) {
            return e.id;
        }
    }

    /**
     * Drops bids; keeps the two or three fields the summary needs. Also drops an auction whose (seller, window) this
     * subtask has just sent (a direct-mapped cache, performance only: has_auction is an OR, and a duplicate reaches
     * the join after its first copy on the same channel, so it is late whenever the first is). Not state: after a
     * restore the cache is empty and duplicates are only sent again.
     */
    static final class Project implements FlatMapFunction<RowData, Ev> {
        private static final int CACHE = 1 << 12;
        private transient Ev ev;
        private transient long[] sentSeller;
        private transient long[] sentWs;

        @Override
        public void flatMap(RowData r, Collector<Ev> out) {
            int t = r.getInt(Plumbing.EVENT_TYPE);
            if (t == Plumbing.BID) {
                return;
            }
            if (ev == null) {
                ev = new Ev();
                sentSeller = new long[CACHE];
                sentWs = new long[CACHE];
            }
            if (t == Plumbing.PERSON) {
                RowData p = r.getRow(Plumbing.PERSON_ROW, 8);
                ev.id = p.getLong(Plumbing.P_ID);
                ev.ts = p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond();
                ev.person = true;
                ev.name = p.isNullAt(Plumbing.P_NAME) ? null : p.getString(Plumbing.P_NAME).toString();
            } else {
                RowData x = r.getRow(Plumbing.AUCTION_ROW, 10);
                long seller = x.getLong(Plumbing.A_SELLER);
                long ts = x.getTimestamp(Plumbing.A_DATE_TIME, 3).getMillisecond();
                long ws = ts - Math.floorMod(ts, Q8Operator.WINDOW);
                int h = (int) (Q8Operator.mix(seller ^ ws) >>> 40) & (CACHE - 1);
                if (sentSeller[h] == seller && sentWs[h] == ws) {
                    return;
                }
                sentSeller[h] = seller;
                sentWs[h] = ws;
                ev.id = seller;
                ev.ts = ts;
                ev.person = false;
                ev.name = null;
            }
            out.collect(ev);
        }
    }
}
