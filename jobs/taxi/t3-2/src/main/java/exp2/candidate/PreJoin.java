// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;

/**
 * Chained to the source, before the shuffle: projects each event to an {@link Ev} and matches a trip's pickup and
 * dropoff when both reach this subtask between two flushes, sending one pair record instead of two. Unmatched sides
 * are sent as they are on every watermark, before every checkpoint barrier, at a record count and at the end of the
 * input, so the buffer is never state. The keyed {@link JoinOp} still applies the uniqueness guards to every record.
 * A record whose trip is already buffered with the same side is forwarded at once (the join's guard then sees both).
 */
final class PreJoin extends AbstractStreamOperator<Ev> implements OneInputStreamOperator<RowData, Ev>, BoundedOneInput {
    static final int CAP = 1 << 18;

    private transient LongLongMap slotOf;
    private transient long[] trip, zone, meta;
    private transient boolean[] live;
    private transient int n;
    private transient Ev e;
    private transient StreamRecord<Ev> rec;

    @Override
    public void open() throws Exception {
        super.open();
        slotOf = new LongLongMap(CAP * 2);
        trip = new long[CAP];
        zone = new long[CAP];
        meta = new long[CAP];
        live = new boolean[CAP];
        e = new Ev();
        rec = new StreamRecord<>(e);
    }

    @Override
    public void processElement(StreamRecord<RowData> r) {
        RowData row = r.getValue();
        long t, z, m;
        if (row.getInt(Plumbing.EVENT_TYPE) == Plumbing.PICKUP) {
            RowData p = row.getRow(Plumbing.PICKUP_ROW, 4);
            if (p.isNullAt(Plumbing.P_TRIP)) return; // joins nothing
            t = p.getLong(Plumbing.P_TRIP);
            m = 0;
            if (p.isNullAt(Plumbing.P_PU_ZONE)) {
                m |= 2;
                z = 0;
            } else {
                z = p.getLong(Plumbing.P_PU_ZONE);
            }
            if (p.isNullAt(Plumbing.P_DATE_TIME)) {
                m |= 4;
            } else {
                m |= Math.floorDiv(p.getTimestamp(Plumbing.P_DATE_TIME, 3).getMillisecond(), 86_400_000L) << 6;
            }
        } else {
            RowData d = row.getRow(Plumbing.DROPOFF_ROW, 6);
            if (d.isNullAt(Plumbing.D_TRIP)) return; // joins nothing
            t = d.getLong(Plumbing.D_TRIP);
            if (d.isNullAt(Plumbing.D_DO_ZONE)) {
                z = 0;
                m = 1 | 2 | 4;
            } else {
                z = d.getLong(Plumbing.D_DO_ZONE);
                m = 1 | 4;
            }
        }
        int i = slotOf.find(t);
        if (i >= 0) {
            int s = (int) slotOf.vals[i];
            if ((meta[s] & 1) != (m & 1)) {
                // the partner: send the pair
                live[s] = false;
                slotOf.remove(t);
                long pz, pm, dz, dm;
                if ((m & 1) == 0) {
                    pz = z;
                    pm = m;
                    dz = zone[s];
                    dm = meta[s];
                } else {
                    pz = zone[s];
                    pm = meta[s];
                    dz = z;
                    dm = m;
                }
                e.trip = t;
                e.zone = pz;
                e.zone2 = dz;
                e.meta = (pm & ~63L) | (pm & 6) | 8 | ((dm & 2) << 3) | ((m & 1) == 0 ? 32 : 0);
                output.collect(rec);
                return;
            }
            // same side twice: send the buffered one first, in partition order, so the join's guard sees the
            // later record as the second one
            live[s] = false;
            slotOf.remove(t);
            send(trip[s], zone[s], meta[s]);
            send(t, z, m);
            return;
        }
        if (n == CAP) flush();
        trip[n] = t;
        zone[n] = z;
        meta[n] = m;
        live[n] = true;
        slotOf.put(t, n);
        n++;
    }

    private void send(long t, long z, long m) {
        e.trip = t;
        e.zone = z;
        e.zone2 = 0;
        e.meta = m;
        output.collect(rec);
    }

    private void flush() {
        for (int s = 0; s < n; s++) {
            if (live[s]) {
                live[s] = false;
                send(trip[s], zone[s], meta[s]);
            }
        }
        n = 0;
        slotOf.clear();
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        flush();
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void endInput() {
        flush();
    }
}
