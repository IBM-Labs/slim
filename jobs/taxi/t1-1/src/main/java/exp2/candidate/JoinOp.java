// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.io.IOException;
import java.util.HashMap;

/**
 * The join (keyed by trip >> 6, so that a 64-trip guard page lives in one key group) under unique_pickup and
 * unique_dropoff: per trip, the waiting side's value (pickup: pu_zone, dropoff: fare) until the partner arrives,
 * then one guard bit "paired". Matched pairs are pre-aggregated per pu_zone and the partials are emitted before
 * every checkpoint barrier and at end of input (the partials are not state).
 *
 * <p>OwnedState entries: (0, trip) waiting pickup, (1, trip) waiting dropoff, (2, trip >> 6) guard page. Entries are
 * marked at the snapshot for what was written in the interval (most waiting pickups live about 10 ms, so they are
 * created and removed between two checkpoints and never reach the store), and per record only for the removal of an
 * entry an earlier checkpoint stored.
 */
public final class JoinOp extends AbstractStreamOperator<Part>
    implements OneInputStreamOperator<Ev, Part>, BoundedOneInput {

    static final long P_PU = 0, P_DO = 1, P_PAGE = 2;
    private static final int DENSE = 1024;

    private static final byte T_PU = 0, T_DO = 1;

    private transient EpochMap wait;      // trip -> waiting side's value (tag T_PU: pu_zone, T_DO: fare; Ev.NULL = NULL)
    private transient EpochMap pages;     // trip >> 6 -> 64 paired bits
    private transient OwnedState st;
    /** Checkpoint interval number; entries written in it are marked at its snapshot if they still exist. */
    private transient int epoch;
    /** Trips inserted into wait / pages dirtied in this interval (marked at the snapshot, not per record). */
    private transient long[] newTrips, newPages;
    private transient int nNewTrips, nNewPages;

    // pending partials (flushed before each barrier)
    private transient long[] cnt, sum, nn;
    private transient boolean[] touched;
    private transient int[] touchedList;
    private transient int nTouched;
    private transient HashMap<Long, long[]> other;
    private transient StreamRecord<Part> outRec;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        wait = new EpochMap(1 << 16);
        pages = new EpochMap(1 << 16);
        epoch = 1;
        newTrips = new long[1 << 16];
        newPages = new long[1 << 12];
        cnt = new long[DENSE];
        sum = new long[DENSE];
        nn = new long[DENSE];
        touched = new boolean[DENSE];
        touchedList = new int[DENSE];
        other = new HashMap<>();
        outRec = new StreamRecord<>(null);
        st = OwnedState.create(this, "join", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                if (part == P_PAGE) {
                    int s = pages.find(id);
                    if (s == -1) return false;
                    out.writeLong(pages.val(s));
                    return true;
                }
                int s = wait.find(id);
                if (s == -1 || wait.tag(s) != (part == P_PU ? T_PU : T_DO)) return false;
                out.writeLong(wait.val(s));
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                long v = in.readLong();
                if (part == P_PAGE) pages.put(id, v, T_PU, 0);
                else wait.put(id, v, part == P_PU ? T_PU : T_DO, 0);
            }
        });
    }

    private boolean paired(long trip) {
        int s = pages.find(trip >> 6);
        return s != -1 && (pages.val(s) & (1L << (trip & 63))) != 0;
    }

    private void pair(long trip, long zone, long fare) {
        long page = trip >> 6;
        int s = pages.find(page);
        long bit = 1L << (trip & 63);
        if (s == -1) {
            pages.put(page, bit, T_PU, epoch);
            logPage(page);
        } else {
            if (pages.ep(s) != epoch) logPage(page);
            pages.set(s, pages.val(s) | bit, epoch);
        }
        if (zone >= 0 && zone < DENSE) {
            int z = (int) zone;
            cnt[z]++;
            if (fare != Ev.NULL) { sum[z] += fare; nn[z]++; }
            if (!touched[z]) { touched[z] = true; touchedList[nTouched++] = z; }
        } else {
            long[] a = other.computeIfAbsent(zone, k -> new long[3]);
            a[0]++;
            if (fare != Ev.NULL) { a[1] += fare; a[2]++; }
        }
    }

    private void logPage(long page) {
        if (nNewPages == newPages.length) newPages = java.util.Arrays.copyOf(newPages, nNewPages * 2);
        newPages[nNewPages++] = page;
    }

    @Override
    public void processElement(StreamRecord<Ev> r) throws Exception {
        Ev e = r.getValue();
        long trip = e.trip;
        byte side = e.kind == 0 ? T_PU : T_DO;
        int s = wait.find(trip);
        if (s != -1) {
            if (wait.tag(s) == side) {
                throw side == T_PU
                    ? new IllegalStateException("guard: unique_pickup: second pickup of trip " + trip)
                    : new IllegalStateException("guard: unique_dropoff: second dropoff of trip " + trip);
            }
            long other = wait.val(s);
            if (wait.ep(s) != epoch) {
                st.changed(side == T_PU ? P_DO : P_PU, trip);  // stored by an earlier checkpoint: delete it
            }
            wait.removeAt(s);
            if (side == T_PU) pair(trip, e.val, other); else pair(trip, other, e.val);
            return;
        }
        if (paired(trip)) {
            throw side == T_PU
                ? new IllegalStateException("guard: unique_pickup: second pickup of trip " + trip)
                : new IllegalStateException("guard: unique_dropoff: second dropoff of trip " + trip);
        }
        wait.put(trip, e.val, side, epoch);
        if (nNewTrips == newTrips.length) newTrips = java.util.Arrays.copyOf(newTrips, nNewTrips * 2);
        newTrips[nNewTrips++] = trip;
    }

    /** Marks the entries written in this interval that still exist, then starts a new interval. */
    private void markEpoch() {
        for (int i = 0; i < nNewTrips; i++) {
            long trip = newTrips[i];
            int s = wait.find(trip);
            if (s != -1 && wait.ep(s) == epoch) {
                st.changedIn(st.keyGroupOf(trip >> 6), wait.tag(s) == T_PU ? P_PU : P_DO, trip);
            }
        }
        for (int i = 0; i < nNewPages; i++) {
            long page = newPages[i];
            st.changedIn(st.keyGroupOf(page), P_PAGE, page);
        }
        nNewTrips = 0;
        nNewPages = 0;
        if (newTrips.length > (1 << 20)) newTrips = new long[1 << 16];
        if (newPages.length > (1 << 20)) newPages = new long[1 << 12];
        epoch++;
    }

    private void emit(long zone, long c, long s, long n) {
        Part p = new Part();
        p.zone = zone;
        p.count = c;
        p.sum = s;
        p.nonNull = n;
        output.collect(outRec.replace(p));
    }

    private void flush() {
        for (int i = 0; i < nTouched; i++) {
            int z = touchedList[i];
            emit(z, cnt[z], sum[z], nn[z]);
            cnt[z] = 0;
            sum[z] = 0;
            nn[z] = 0;
            touched[z] = false;
        }
        nTouched = 0;
        if (!other.isEmpty()) {
            for (var en : other.entrySet()) {
                long[] a = en.getValue();
                emit(en.getKey(), a[0], a[1], a[2]);
            }
            other.clear();
        }
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        markEpoch();
        st.snapshot();
    }

    @Override
    public void endInput() {
        flush();
    }
}
