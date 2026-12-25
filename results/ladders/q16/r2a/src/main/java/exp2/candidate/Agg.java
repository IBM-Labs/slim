// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
package exp2.candidate;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.InternalTimer;
import org.apache.flink.streaming.api.operators.InternalTimerService;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Triggerable;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import java.time.LocalDate;
import java.util.Collections;
import java.util.LinkedHashMap;

/**
 * The q16 aggregate, keyed by channel, one summary per (channel, day) (Stage 3): max minute, the 12 counts, and the
 * bidder and auction id sets with their rank masks. Ablation rung r2: all of it in Flink-managed keyed state, per
 * (key, namespace "channel|day"): {@code ValueState<long[13]> "header"} (the 12 counts, then the max minute),
 * {@code MapState<Long, Byte> "bidders"} and {@code "auctions"} (id -> 4-bit rank mask), read and written per record.
 * Upserts of the changed (channel, day) are emitted on every watermark, before every barrier and at end of input
 * (a transient list of the changed namespaces, empty at every checkpoint). A day is retired once the watermark
 * passes its end (its last row is final): an event-time timer per (key, channel, day) at the day's last millisecond
 * clears its state; a later record of a retired day violates no_late_bids and stops the job (the last retired day is
 * a per-subtask scalar in Flink-managed union operator state, restored as the maximum).
 */
final class Agg extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<B16, RowData>, Triggerable<Integer, String>, BoundedOneInput {
    static final long DAY = 86_400_000L;

    /** a (channel, day) changed since the last emission */
    static final class Dirty {
        final Integer key;
        final String ns, channel;
        final long day;

        Dirty(Integer key, String ns, String channel, long day) {
            this.key = key;
            this.ns = ns;
            this.channel = channel;
            this.day = day;
        }
    }

    private transient ValueStateDescriptor<long[]> headerDesc;
    private transient MapStateDescriptor<Long, Byte> biddersDesc, auctionsDesc;
    private transient InternalTimerService<String> timers;
    private transient ListState<Long> retiredState;
    private transient LinkedHashMap<String, Dirty> dirtyList;
    private transient long retiredDay, curWm;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        headerDesc = new ValueStateDescriptor<>("header", TypeInformation.of(long[].class));
        biddersDesc = new MapStateDescriptor<>("bidders", Types.LONG, Types.BYTE);
        auctionsDesc = new MapStateDescriptor<>("auctions", Types.LONG, Types.BYTE);
        dirtyList = new LinkedHashMap<>();
        retiredDay = Long.MIN_VALUE;
        curWm = Long.MIN_VALUE;
        retiredState = context.getOperatorStateStore()
            .getUnionListState(new ListStateDescriptor<>("retired", LongSerializer.INSTANCE));
        if (context.isRestored()) {
            for (Long d : retiredState.get()) {
                retiredDay = Math.max(retiredDay, d);
            }
        }
        if (retiredDay != Long.MIN_VALUE) {
            curWm = retiredDay >= Long.MAX_VALUE / (2 * DAY) ? Long.MAX_VALUE : (retiredDay + 1) * DAY - 1;
        }
    }

    @Override
    public void open() throws Exception {
        super.open();
        timers = getInternalTimerService("retire", StringSerializer.INSTANCE, this);
    }

    private ValueState<long[]> header(String ns) throws Exception {
        return getPartitionedState(ns, StringSerializer.INSTANCE, headerDesc);
    }

    private MapState<Long, Byte> ids(String ns, MapStateDescriptor<Long, Byte> d) throws Exception {
        return getPartitionedState(ns, StringSerializer.INSTANCE, d);
    }

    @Override
    public void processElement(StreamRecord<B16> r) throws Exception {
        B16 v = r.getValue();
        long day = Math.floorDiv(v.ts, DAY);
        if (day <= retiredDay && v.ts <= curWm) {
            throw new IllegalStateException("guard: no_late_bids: bid at " + v.ts + " of channel "
                + (v.channel != null ? v.channel : Chan.name(v.ck))
                + " for day " + day + " (retired), watermark " + curWm);
        }
        String channel = v.channel != null ? v.channel : Chan.name(v.ck);
        String ns = channel + "|" + day;
        ValueState<long[]> hs = header(ns);
        long[] cnt = hs.value();
        if (cnt == null) {
            cnt = new long[13];
            cnt[12] = -1;
            // retire the (channel, day) once the watermark passes the end of its day
            timers.registerEventTimeTimer(ns, (day + 1) * DAY - 1);
        }
        int rank = (v.flags >>> 2) & 3;
        cnt[0] += v.n;
        if (rank != 0) {
            cnt[rank] += v.n;
        }
        int minute = (int) (Math.floorMod(v.ts, DAY) / 60_000L);
        if (minute > cnt[12]) {
            cnt[12] = minute;
        }
        int add = rank == 0 ? 1 : 1 | (1 << rank);
        if ((v.flags & 1) != 0) {
            int fresh = or(ids(ns, biddersDesc), v.bidder, add);
            if (fresh != 0) {
                bump(cnt, 4, fresh);
            }
        }
        if ((v.flags & 2) != 0) {
            int fresh = or(ids(ns, auctionsDesc), v.auction, add);
            if (fresh != 0) {
                bump(cnt, 8, fresh);
            }
        }
        hs.update(cnt);
        if (!dirtyList.containsKey(ns)) {
            dirtyList.put(ns, new Dirty(v.ck, ns, channel, day));
        }
    }

    /** ORs add into id's mask (inserting it if new); returns the bits that were new. */
    private static int or(MapState<Long, Byte> m, long id, int add) throws Exception {
        Byte old = m.get(id);
        int was = old == null ? 0 : old;
        int fresh = add & ~was;
        if (fresh != 0) {
            m.put(id, (byte) (was | add));
        }
        return fresh;
    }

    private static void bump(long[] cnt, int base, int fresh) {
        for (int bit = 0; bit < 4; bit++) {
            if ((fresh & (1 << bit)) != 0) {
                cnt[base + bit]++;
            }
        }
    }

    private void emitDirty() throws Exception {
        for (Dirty d : dirtyList.values()) {
            setCurrentKey(d.key);
            long[] cnt = header(d.ns).value();
            Object[] f = new Object[15];
            f[0] = StringData.fromString(d.channel);
            f[1] = StringData.fromString(LocalDate.ofEpochDay(d.day).toString());
            int m = (int) cnt[12];
            f[2] = StringData.fromString(String.format("%02d:%02d", m / 60, m % 60));
            for (int i = 0; i < 12; i++) {
                f[3 + i] = cnt[i];
            }
            output.collect(new StreamRecord<>(GenericRowData.of(f)));
        }
        dirtyList.clear();
    }

    @Override
    public void onEventTime(InternalTimer<Integer, String> timer) throws Exception {
        String ns = timer.getNamespace();
        header(ns).clear();
        ids(ns, biddersDesc).clear();
        ids(ns, auctionsDesc).clear();
    }

    @Override
    public void onProcessingTime(InternalTimer<Integer, String> timer) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long wm = mark.getTimestamp();
        if (wm > curWm) {
            curWm = wm;
        }
        emitDirty();
        long retire = wm == Long.MAX_VALUE ? Long.MAX_VALUE / (2 * DAY) : Math.floorDiv(wm + 1, DAY) - 1;
        if (retire > retiredDay) {
            retiredDay = retire;
        }
        // fires the timers of the days whose end the watermark passed (clearing their state), then forwards it
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        emitDirty();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        retiredState.update(Collections.singletonList(retiredDay));
    }

    @Override
    public void endInput() throws Exception {
        emitDirty();
    }
}
