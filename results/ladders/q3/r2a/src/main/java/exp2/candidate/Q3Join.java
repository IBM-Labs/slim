// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.util.Collector;

/**
 * The q3 join, keyed by seller = person id (Stage 3 summary), in Flink-managed keyed state (ablation rung r2a: r2
 * with the pre-filter moved behind the shuffle: the operator receives the raw person and auction events, applies
 * {@link Q3Job.PreFilter} to each and joins its output as r2 does).
 *
 * <p>Per key (person id = seller): {@code person}, a ValueState holding (state index, name, city) once the person
 * has arrived: unset = unseen, state index 0 = person seen but not in OR/ID/CA (name and city not kept), otherwise
 * 1/2/3 = OR/ID/CA with the name and city ({@link #NULL} for null). The person state is also the person_unique
 * guard's seen-set. {@code pending}, a ListState of the auction ids of the seller (with multiplicity: auction_unique
 * is not relied on) that arrived before the seller's person, cleared when the person arrives.
 */
final class Q3Join extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<RowData, RowData> {
    private static final int OTHER = 0;

    /** Stands for a null name or city (tuples cannot hold null). */
    static final String NULL = "\u0000null";

    private transient ValueState<Tuple3<Integer, String, String>> person;
    private transient ListState<Long> pending;
    private transient Q3Job.PreFilter preFilter;
    private transient Last last;

    /** Holds the (at most one) projected record PreFilter emits for the current event. */
    static final class Last implements Collector<Q3Job.Rec> {
        Q3Job.Rec r;

        @Override
        public void collect(Q3Job.Rec x) {
            r = x;
        }

        @Override
        public void close() {}
    }

    @Override
    public void open() throws Exception {
        super.open();
        person = getRuntimeContext().getState(
            new ValueStateDescriptor<>("person", Types.TUPLE(Types.INT, Types.STRING, Types.STRING)));
        pending = getRuntimeContext().getListState(new ListStateDescriptor<>("pending", Types.LONG));
        preFilter = new Q3Job.PreFilter();
        last = new Last();
    }

    private static StringData str(String s) {
        return NULL.equals(s) ? null : StringData.fromString(s);
    }

    private void emit(Tuple3<Integer, String, String> v, long aid) {
        int si = v.f0;
        GenericRowData r = new GenericRowData(4);
        r.setField(0, str(v.f1));
        r.setField(1, str(v.f2));
        r.setField(2, StringData.fromString(si == 1 ? "OR" : si == 2 ? "ID" : "CA"));
        r.setField(3, aid);
        output.collect(new StreamRecord<>(r));
    }

    @Override
    public void processElement(StreamRecord<RowData> record) throws Exception {
        last.r = null;
        preFilter.flatMap(record.getValue(), last);
        Q3Job.Rec r = last.r;
        if (r == null) {
            return;
        }
        long key = r.f0;
        long aid = r.f1;
        Tuple3<Integer, String, String> v = person.value();
        if (aid != -1) {
            // category-10 auction of seller key
            if (v != null && v.f0 == OTHER) {
                return;
            }
            if (v != null) {
                emit(v, aid);
                return;
            }
            pending.add(aid);
            return;
        }
        // person
        if (v != null) {
            throw new IllegalStateException("guard: person_unique: person id " + key + " seen twice");
        }
        String state = r.f4;
        int si = state.equals("OR") ? 1 : state.equals("ID") ? 2 : state.equals("CA") ? 3 : 0;
        if (si == 0) {
            v = new Tuple3<>(OTHER, "", "");
        } else {
            v = new Tuple3<>(si, r.f2, r.f3);
        }
        person.update(v);
        Iterable<Long> l = pending.get();
        if (l != null && l.iterator().hasNext()) {
            if (v.f0 != OTHER) {
                for (Long id : l) {
                    emit(v, id);
                }
            }
            pending.clear();
        }
    }
}
