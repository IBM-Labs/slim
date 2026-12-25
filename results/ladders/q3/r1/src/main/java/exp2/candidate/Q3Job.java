// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.java.functions.KeySelector;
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

import java.util.Map;

/**
 * Nexmark q3 (see q3.sql), plain DataStream translation: all persons and auctions are keyed by
 * person id / seller and go to one keyed operator, which applies the query's filters and keeps,
 * per key, the qualifying person rows and category-10 auction rows in Flink-managed ListState
 * (symmetric hash join). Each joined row is emitted once, when its second side arrives.
 * Output: append-only stream (the multiset of rows is the result), columns as in q3.sql.
 */
public final class Q3Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"name", "city", "state", "id"},
        new LogicalType[] {Plumbing.varchar(), Plumbing.varchar(), Plumbing.varchar(), new BigIntType()});

    static final String[] KEY = {};

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();   // ablation: the object-reuse step
        DataStream<RowData> events = Plumbing.events(env, a);

        // Only the event types the query reads (persons, auctions); rows without a join key cannot join.
        DataStream<RowData> rows = events
            .filter(e -> key(e) != null).name("persons-auctions")
            .keyBy(new KeyOf())
            .process(new JoinFn())
            .returns(InternalTypeInfo.of(OUT))
            .name("q3-join");

        Plumbing.sink(rows, OUT, KEY, a);
        env.execute(a.get("job-name"));
    }

    /** Person id of a person, seller of an auction, null otherwise (bids, null keys). */
    static Long key(RowData e) {
        int t = e.getInt(Plumbing.EVENT_TYPE);
        if (t == Plumbing.PERSON) {
            RowData p = e.getRow(Plumbing.PERSON_ROW, 8);
            return p.isNullAt(Plumbing.P_ID) ? null : p.getLong(Plumbing.P_ID);
        }
        if (t == Plumbing.AUCTION) {
            RowData au = e.getRow(Plumbing.AUCTION_ROW, 10);
            return au.isNullAt(Plumbing.A_SELLER) ? null : au.getLong(Plumbing.A_SELLER);
        }
        return null;
    }

    static final class KeyOf implements KeySelector<RowData, Long> {
        @Override
        public Long getKey(RowData e) {
            return key(e);
        }
    }

    static final class JoinFn extends KeyedProcessFunction<Long, RowData, RowData> {
        private static final StringData OR = StringData.fromString("OR");
        private static final StringData ID = StringData.fromString("ID");
        private static final StringData CA = StringData.fromString("CA");

        private transient ListState<RowData> persons;
        private transient ListState<RowData> auctions;

        @Override
        public void open(OpenContext ctx) {
            persons = getRuntimeContext().getListState(
                new ListStateDescriptor<>("persons", InternalTypeInfo.of(Plumbing.PERSON_TYPE)));
            auctions = getRuntimeContext().getListState(
                new ListStateDescriptor<>("auctions", InternalTypeInfo.of(Plumbing.AUCTION_TYPE)));
        }

        @Override
        public void processElement(RowData e, Context ctx, Collector<RowData> out) throws Exception {
            if (e.getInt(Plumbing.EVENT_TYPE) == Plumbing.PERSON) {
                RowData p = e.getRow(Plumbing.PERSON_ROW, 8);
                if (p.isNullAt(Plumbing.P_STATE)) {
                    return;
                }
                StringData st = p.getString(Plumbing.P_STATE);
                if (!(st.equals(OR) || st.equals(ID) || st.equals(CA))) {
                    return;
                }
                for (RowData au : auctions.get()) {
                    out.collect(joined(p, au));
                }
                persons.add(p);
            } else {
                RowData au = e.getRow(Plumbing.AUCTION_ROW, 10);
                if (au.isNullAt(Plumbing.A_CATEGORY) || au.getLong(Plumbing.A_CATEGORY) != 10L) {
                    return;
                }
                for (RowData p : persons.get()) {
                    out.collect(joined(p, au));
                }
                auctions.add(au);
            }
        }

        private static RowData joined(RowData p, RowData au) {
            GenericRowData o = new GenericRowData(4);
            o.setField(0, p.isNullAt(Plumbing.P_NAME) ? null : p.getString(Plumbing.P_NAME));
            o.setField(1, p.isNullAt(Plumbing.P_CITY) ? null : p.getString(Plumbing.P_CITY));
            o.setField(2, p.getString(Plumbing.P_STATE));
            o.setField(3, au.isNullAt(Plumbing.A_ID) ? null : au.getLong(Plumbing.A_ID));
            return o;
        }
    }
}
