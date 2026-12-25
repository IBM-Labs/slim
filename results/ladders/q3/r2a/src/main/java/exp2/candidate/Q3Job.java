// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q3 (see q3.sql), ablation rung r2a: r2 without the pre-filter before the shuffle. As in the plain
 * translation (r0), only bids and rows without a join key are dropped there; every person and auction is shuffled
 * raw, keyed by seller = person id, to one keyed operator ({@link Q3Join}), which applies {@link PreFilter} to each
 * record itself and joins its output on Flink-managed keyed state. See stage5/NOTES.md and REPORT.md.
 */
public final class Q3Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"name", "city", "state", "id"},
        new LogicalType[] {Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType()});

    /** The skeleton's KEY (no key: append-only); a method, not a static array field (code scan). */
    static String[] key() {
        return new String[] {};
    }

    /**
     * Projected record (f0 key, f1 auction id or -1 for a person, f2 name, f3 city, f4 state or "" for a person
     * outside OR/ID/CA). A Flink tuple: its serializer needs no reflection. Tuples cannot hold null: a null name or
     * city is sent as {@link Q3Join#NULL}.
     */
    public static final class Rec extends Tuple5<Long, Long, String, String, String> {
        public Rec() {}

        Rec(long key, long aid, String name, String city, String state) {
            super(key, aid, name, city, state);
        }
    }

    /** Drops what the join summary never reads (bids, auctions of other categories); keeps every person (guard). */
    static final class PreFilter implements FlatMapFunction<RowData, Rec> {
        @Override
        public void flatMap(RowData e, Collector<Rec> out) {
            int t = e.getInt(Plumbing.EVENT_TYPE);
            if (t == Plumbing.BID) {
                return;
            }
            if (t == Plumbing.AUCTION) {
                RowData a = e.getRow(Plumbing.AUCTION_ROW, 10);
                if (a.getLong(Plumbing.A_CATEGORY) != 10) {
                    return;
                }
                out.collect(new Rec(a.getLong(Plumbing.A_SELLER), a.getLong(Plumbing.A_ID), "", "", ""));
                return;
            }
            RowData p = e.getRow(Plumbing.PERSON_ROW, 8);
            String st = p.isNullAt(Plumbing.P_STATE) ? null : p.getString(Plumbing.P_STATE).toString();
            if ("OR".equals(st) || "ID".equals(st) || "CA".equals(st)) {
                out.collect(new Rec(p.getLong(Plumbing.P_ID), -1L,
                    p.isNullAt(Plumbing.P_NAME) ? Q3Join.NULL : p.getString(Plumbing.P_NAME).toString(),
                    p.isNullAt(Plumbing.P_CITY) ? Q3Join.NULL : p.getString(Plumbing.P_CITY).toString(), st));
            } else {
                out.collect(new Rec(p.getLong(Plumbing.P_ID), -1L, "", "", ""));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        // r2a: no pre-filter before the shuffle; only the plain translation's (r0) event-type / null-key filter.
        DataStream<RowData> rows = events.filter(e -> key(e) != null).name("persons-auctions")
            .keyBy(e -> key(e), Types.LONG)
            .transform("q3-join", InternalTypeInfo.of(OUT), new Q3Join());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    /** Person id of a person, seller of an auction, null otherwise (bids, null keys); as in r0. */
    static Long key(RowData e) {
        int t = e.getInt(Plumbing.EVENT_TYPE);
        if (t == Plumbing.PERSON) {
            RowData p = e.getRow(Plumbing.PERSON_ROW, 8);
            return p.isNullAt(Plumbing.P_ID) ? null : p.getLong(Plumbing.P_ID);
        }
        if (t == Plumbing.AUCTION) {
            RowData x = e.getRow(Plumbing.AUCTION_ROW, 10);
            return x.isNullAt(Plumbing.A_SELLER) ? null : x.getLong(Plumbing.A_SELLER);
        }
        return null;
    }
}
