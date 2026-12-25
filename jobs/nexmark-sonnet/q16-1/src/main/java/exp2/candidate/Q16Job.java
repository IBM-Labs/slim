// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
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
 * Nexmark q16 (channel statistics per day), see q16.sql. The plumbing (source, decoding, sink) is
 * fixed in {@link Plumbing}; everything between {@code events} and {@code sink} is yours to
 * change.
 *
 * <p>This starting version mirrors the stock plan with Flink-managed keyed state:
 * <ol>
 *   <li>{@link Distinct}, keyed by (channel, day, kind, id mod 1024): per distinct bidder (kind 0)
 *       or auction (kind 1) id, the bit mask of price ranks seen; emits count deltas for ids or
 *       ranks seen for the first time, plus plain bid counts and the latest minute from kind 0.
 *   <li>{@link PerGroup}, keyed by (channel, day): adds up the deltas, tracks max(minute), and emits
 *       an upsert of the q16 row about once per second while it changes, and at end of input.
 * </ol>
 *
 * <p>Output: upsert stream keyed by (channel, day), columns as in q16.sql.
 */
public final class Q16Job {
    static final RowType OUT;

    static {
        String[] counts = {"total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "total_bidders",
            "rank1_bidders", "rank2_bidders", "rank3_bidders", "total_auctions", "rank1_auctions", "rank2_auctions",
            "rank3_auctions"};
        String[] names = new String[15];
        LogicalType[] types = new LogicalType[15];
        names[0] = "channel"; names[1] = "day"; names[2] = "minute";
        types[0] = Plumbing.varchar(); types[1] = Plumbing.varchar(); types[2] = Plumbing.varchar();
        for (int i = 0; i < 12; i++) {
            names[3 + i] = counts[i];
            types[3 + i] = new BigIntType();
        }
        OUT = Plumbing.row(names, types);
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();

        DataStream<Bid16> bids = Plumbing.events(env, a)
            .flatMap(new Project())
            .returns(new Bid16Ser.Info())
            .name("bids");

        DataStream<RowData> rows = bids
            .keyBy(b -> b.chKey)
            .transform("group", InternalTypeInfo.of(OUT), new Q16Group());

        Plumbing.sink(rows, OUT, new String[] {"channel", "day"}, a);
        env.execute(a.get("job-name"));
    }

    /** Pre-filter and projection, chained to the source: bids only, to the few fields the summary keeps. */
    static final class Project implements FlatMapFunction<RowData, Bid16> {
        private transient Bid16 out;
        private transient java.util.HashMap<org.apache.flink.table.data.StringData, long[]> names;

        @Override
        public void flatMap(RowData e, Collector<Bid16> c) {
            if (e.getInt(Plumbing.EVENT_TYPE) != Plumbing.BID) {
                return;
            }
            if (out == null) {
                out = new Bid16();
                names = new java.util.HashMap<>();
            }
            RowData b = e.getRow(Plumbing.BID_ROW, 7);
            long ms = b.getTimestamp(Plumbing.B_DATE_TIME, 3).getMillisecond();
            long day = Math.floorDiv(ms, 86_400_000L);
            long p = b.getLong(Plumbing.B_PRICE);
            org.apache.flink.table.data.StringData ch = b.getString(Plumbing.B_CHANNEL);
            long[] info = names.get(ch);
            if (info == null) {
                String name = ch.toString();
                info = new long[] {Bid16.key(name), 0};
                names.put(org.apache.flink.table.data.StringData.fromString(name), info);
            }
            out.chKey = info[0];
            out.channel = null;
            if (info[1] == 0) {
                info[1] = 1;
                out.channel = ch.toString();
            }
            out.day = (int) day;
            out.minute = (int) ((ms - day * 86_400_000L) / 60_000L);
            out.band = p < 10_000 ? 0 : p < 1_000_000 ? 1 : 2;
            out.bidder = b.getLong(Plumbing.B_BIDDER);
            out.auction = b.getLong(Plumbing.B_AUCTION);
            c.collect(out);
        }
    }
}
