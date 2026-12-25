// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Map;

/**
 * Nexmark q16 (channel statistics per day), see q16.sql. The plumbing (source, decoding, sink) is
 * fixed in {@link Plumbing}; everything between {@code events} and {@code sink} is yours to
 * change.
 *
 * <p>Stateless projection chained to the source, then one aggregate per channel in Flink keyed state (see {@link Project}, {@link Agg}).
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

        DataStream<RowData> rows = Plumbing.events(env, a)
            .transform("project", new B16Info(), new Project())
            .keyBy(new ByChannel())
            .transform("agg", InternalTypeInfo.of(OUT), new Agg());

        Plumbing.sink(rows, OUT, new String[] {"channel", "day"}, a);
        env.execute(a.get("job-name"));
    }

    static final class ByChannel implements KeySelector<B16, Integer> {
        @Override
        public Integer getKey(B16 b) {
            return b.ck;
        }
    }
}
