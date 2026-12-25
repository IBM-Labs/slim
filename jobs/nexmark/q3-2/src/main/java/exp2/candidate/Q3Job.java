// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Nexmark q3. A pre-filter chained to the source keeps only category-10 auctions (id, seller) and persons (id, a
 * state code, and name/city for OR/ID/CA), then a join keyed by person id keeps its state on the heap
 * ({@link Q3Join}), checkpointed through {@link OwnedState}.
 */
public final class Q3Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"name", "city", "state", "id"},
        new LogicalType[] {Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType()});

    /** Output key (append-only: none), as a fresh array so no static array is shared. */
    static String[] key() {
        return new String[0];
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        DataStream<J> in = events.flatMap(new PreFilter()).returns(TypeInformation.of(J.class)).name("prefilter");
        DataStream<RowData> rows = in.keyBy(new KeyOf())
            .transform("q3-join", InternalTypeInfo.of(OUT), new Q3Join());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }

    static final class KeyOf implements KeySelector<J, Long> {
        @Override
        public Long getKey(J j) {
            return j.key;
        }
    }

    /** State code of a person: 2 = OR, 3 = ID, 4 = CA, 1 = any other (or null). */
    static byte stateCode(StringData s) {
        if (s == null) {
            return 1;
        }
        byte[] b = s.toBytes();
        if (b.length != 2) {
            return 1;
        }
        if (b[0] == 'O' && b[1] == 'R') {
            return 2;
        }
        if (b[0] == 'I' && b[1] == 'D') {
            return 3;
        }
        if (b[0] == 'C' && b[1] == 'A') {
            return 4;
        }
        return 1;
    }

    static final class PreFilter implements FlatMapFunction<RowData, J> {
        @Override
        public void flatMap(RowData e, Collector<J> out) {
            int t = e.getInt(Plumbing.EVENT_TYPE);
            if (t == Plumbing.AUCTION) {
                RowData r = e.getRow(Plumbing.AUCTION_ROW, 10);
                if (r.isNullAt(Plumbing.A_CATEGORY) || r.getLong(Plumbing.A_CATEGORY) != 10
                    || r.isNullAt(Plumbing.A_SELLER) || r.isNullAt(Plumbing.A_ID)) {
                    return;
                }
                J j = new J();
                j.kind = 0;
                j.key = r.getLong(Plumbing.A_SELLER);
                j.id = r.getLong(Plumbing.A_ID);
                out.collect(j);
            } else if (t == Plumbing.PERSON) {
                RowData r = e.getRow(Plumbing.PERSON_ROW, 8);
                if (r.isNullAt(Plumbing.P_ID)) {
                    return; // a NULL id never joins
                }
                J j = new J();
                j.key = r.getLong(Plumbing.P_ID);
                j.kind = stateCode(r.isNullAt(Plumbing.P_STATE) ? null : r.getString(Plumbing.P_STATE));
                if (j.kind >= 2) {
                    j.name = r.isNullAt(Plumbing.P_NAME) ? null : r.getString(Plumbing.P_NAME).toBytes().clone();
                    j.city = r.isNullAt(Plumbing.P_CITY) ? null : r.getString(Plumbing.P_CITY).toBytes().clone();
                }
                out.collect(j);
            }
        }
    }
}
