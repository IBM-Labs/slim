// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;

/**
 * The q16 aggregate, keyed by channel, one summary per (channel, day) (Stage 3): max minute, the 12 counts, and the
 * bidder and auction id sets with their rank masks, on the heap ({@link IdTable}), checkpointed through
 * {@link OwnedState}: entry (4c, 0) the header, (4c+1, b) and (4c+2, b) the insertion block b of 64 bidders or auctions with their masks, (-1, 0) the last retired
 * day; c = st.code("channel|day"). Upserts of the changed keys are emitted on every watermark, before every barrier
 * and at end of input. A day is retired once the watermark passes its end (its last row is final); a later record
 * of a retired day violates no_late_bids and stops the job.
 */
final class Agg extends AbstractStreamOperator<RowData> implements OneInputStreamOperator<B16, RowData>, BoundedOneInput {
    static final long DAY = 86_400_000L;

    static final class Header {
        String channel;
        StringData chSd, daySd;
        long day, code;
        int kg;
        int maxMinute = -1;
        final long[] cnt = new long[12];
        final IdLog bidders = new IdLog(), auctions = new IdLog();
        boolean dirty;
        Header next;
    }

    /** coded channels (Chan) by code, chained by day; other channels by name */
    private transient Header[] byCk;
    private transient HashMap<String, Header> byChannel;
    private transient HashMap<Long, Header> byCode;
    private transient ArrayList<Header> dirtyList;
    private transient OwnedState st;
    private transient long[] scratch;
    private transient KeyGroupRange range;
    private transient long retiredDay, curWm, minLiveDay, epoch;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        byChannel = new HashMap<>();
        byCk = new Header[1 << 14];
        scratch = new long[IdLog.BLOCK];
        byCode = new HashMap<>();
        dirtyList = new ArrayList<>();
        retiredDay = Long.MIN_VALUE;
        curWm = Long.MIN_VALUE;
        st = OwnedState.create(this, "q16", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                if (part == -1) {
                    out.writeLong(retiredDay);
                    return true;
                }
                Header h = byCode.get(part >> 2);
                if (h == null) {
                    return false;
                }
                int k = (int) (part & 3);
                if (k == 0) {
                    out.writeInt(h.maxMinute);
                    for (long c : h.cnt) {
                        out.writeLong(c);
                    }
                    return true;
                }
                IdLog l = k == 1 ? h.bidders : h.auctions;
                int from = (int) (id << IdLog.BLOCK_SHIFT), to = Math.min(l.len, from + IdLog.BLOCK);
                if (from >= to) {
                    return false;
                }
                out.writeByte(to - from);
                // the block's ids sorted (id << 4 | mask), when all fit; restore does not depend on the order
                int n = to - from;
                boolean sortable = true;
                for (int p = from; p < to; p++) {
                    if ((l.ids[p] >>> 59) != 0) {
                        sortable = false;
                        break;
                    }
                }
                long prev = 0;
                if (sortable) {
                    for (int p = from; p < to; p++) {
                        scratch[p - from] = (l.ids[p] << 4) | (l.masks[p] & 15);
                    }
                    java.util.Arrays.sort(scratch, 0, n);
                    for (int i = 0; i < n; i++) {
                        long x = scratch[i] >>> 4;
                        long d = x - prev;
                        prev = x;
                        writeVar(out, (d << 1) ^ (d >> 63), (int) (scratch[i] & 15));
                    }
                    return true;
                }
                for (int p = from; p < to; p++) {
                    long d = l.ids[p] - prev;
                    prev = l.ids[p];
                    long z = (d << 1) ^ (d >> 63);
                    writeVar(out, z, l.masks[p]);
                }
                return true;
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == -1) {
                    retiredDay = Math.max(retiredDay, in.readLong());
                    return;
                }
                long c = part >> 2;
                Header h = byCode.get(c);
                if (h == null) {
                    h = new Header();
                    h.code = c;
                    h.kg = kg;
                    byCode.put(c, h);
                }
                int k = (int) (part & 3);
                if (k == 0) {
                    h.maxMinute = in.readInt();
                    for (int i = 0; i < 12; i++) {
                        h.cnt[i] = in.readLong();
                    }
                } else {
                    IdLog l = k == 1 ? h.bidders : h.auctions;
                    int n = in.readUnsignedByte(), from = (int) (id << IdLog.BLOCK_SHIFT);
                    long prev = 0;
                    for (int i = 0; i < n; i++) {
                        int b = in.readUnsignedByte();
                        int m = b & 15;
                        long z = (b >>> 4) & 7;
                        int shift = 3;
                        while ((b & 0x80) != 0) {
                            b = in.readUnsignedByte();
                            z |= (long) (b & 0x7f) << shift;
                            shift += 7;
                        }
                        long x = prev + ((z >>> 1) ^ -(z & 1));
                        prev = x;
                        l.putAt(from + i, x, m);
                    }
                }
            }
        });
        range = st.keyGroups();
        minLiveDay = Long.MAX_VALUE;
        for (Header h : byCode.values()) {
            h.bidders.reindex();
            h.auctions.reindex();
            String s = st.string(h.code);
            int bar = s.lastIndexOf('|');
            h.channel = s.substring(0, bar);
            h.day = Long.parseLong(s.substring(bar + 1));
            index(h);
            minLiveDay = Math.min(minLiveDay, h.day);
        }
        if (retiredDay != Long.MIN_VALUE) {
            curWm = retiredDay >= Long.MAX_VALUE / (2 * DAY) ? Long.MAX_VALUE : (retiredDay + 1) * DAY - 1;
        }
    }

    private void index(Header h) {
        int ck = Chan.code(h.channel);
        if (ck >= 0) {
            if (ck >= byCk.length) {
                byCk = java.util.Arrays.copyOf(byCk, Math.max(ck + 1, 2 * byCk.length));
            }
            h.next = byCk[ck];
            byCk[ck] = h;
        } else {
            h.next = byChannel.get(h.channel);
            byChannel.put(h.channel, h);
        }
    }

    @Override
    public void processElement(StreamRecord<B16> r) {
        B16 v = r.getValue();
        long day = Math.floorDiv(v.ts, DAY);
        if (day <= retiredDay && v.ts <= curWm) {
            throw new IllegalStateException("guard: no_late_bids: bid at " + v.ts + " of channel "
                + (v.channel != null ? v.channel : Chan.name(v.ck))
                + " for day " + day + " (retired), watermark " + curWm);
        }
        String chName = v.channel;
        Header first;
        int code = chName == null ? v.ck : -1;
        if (chName == null) {
            first = code < byCk.length ? byCk[code] : null;
        } else {
            first = byChannel.get(chName);
        }
        Header h = first;
        while (h != null && h.day != day) {
            h = h.next;
        }
        if (h == null) {
            h = new Header();
            h.channel = chName != null ? chName : Chan.name(code);
            h.day = day;
            h.code = st.code(h.channel + "|" + day);
            h.kg = st.currentKeyGroup();
            index(h);
            byCode.put(h.code, h);
            minLiveDay = Math.min(minLiveDay, day);
        }
        long c4 = h.code << 2;
        int rank = (v.flags >>> 2) & 3;
        long[] cnt = h.cnt;
        cnt[0] += v.n;
        if (rank != 0) {
            cnt[rank] += v.n;
        }
        int minute = (int) (Math.floorMod(v.ts, DAY) / 60_000L);
        if (minute > h.maxMinute) {
            h.maxMinute = minute;
        }
        int add = rank == 0 ? 1 : 1 | (1 << rank);
        if ((v.flags & 1) != 0) {
            IdLog l = h.bidders;
            int fresh = l.or(v.bidder, add);
            if (fresh != 0) {
                mark(l, c4 + 1);
                bump(cnt, 4, fresh);
            }
        }
        if ((v.flags & 2) != 0) {
            IdLog l = h.auctions;
            int fresh = l.or(v.auction, add);
            if (fresh != 0) {
                mark(l, c4 + 2);
                bump(cnt, 8, fresh);
            }
        }
        if (!h.dirty) {
            h.dirty = true;
            dirtyList.add(h);
            st.changed(c4, 0);
        }
    }

    /** First byte: continuation bit, 3 low bits of z, mask; then 7 bits of z per byte. */
    private static void writeVar(DataOutputView out, long z, int mask) throws IOException {
        int b = (int) ((z & 7) << 4) | (mask & 15);
        z >>>= 3;
        while (z != 0) {
            out.writeByte(b | 0x80);
            b = (int) (z & 0x7f);
            z >>>= 7;
        }
        out.writeByte(b);
    }

    /** Marks the block of l.last changed, once per block and checkpoint. */
    private void mark(IdLog l, long part) {
        int b = l.last >>> IdLog.BLOCK_SHIFT;
        if (b != l.markBlock || l.markEpoch != epoch) {
            l.markBlock = b;
            l.markEpoch = epoch;
            st.changed(part, b);
        }
    }

    private static void bump(long[] cnt, int base, int fresh) {
        for (int bit = 0; bit < 4; bit++) {
            if ((fresh & (1 << bit)) != 0) {
                cnt[base + bit]++;
            }
        }
    }

    private void emitDirty() {
        for (Header h : dirtyList) {
            h.dirty = false;
            Object[] f = new Object[15];
            if (h.chSd == null) {
                h.chSd = StringData.fromString(h.channel);
                h.daySd = StringData.fromString(LocalDate.ofEpochDay(h.day).toString());
            }
            f[0] = h.chSd;
            f[1] = h.daySd;
            int m = h.maxMinute;
            f[2] = StringData.fromString(String.format("%02d:%02d", m / 60, m % 60));
            for (int i = 0; i < 12; i++) {
                f[3 + i] = h.cnt[i];
            }
            output.collect(new StreamRecord<>(GenericRowData.of(f)));
        }
        dirtyList.clear();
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
            for (int kg = range.getStartKeyGroup(); kg <= range.getEndKeyGroup(); kg++) {
                st.changedIn(kg, -1, 0);
            }
            if (minLiveDay <= retire) {
                minLiveDay = Long.MAX_VALUE;
                Iterator<Header> it = byCode.values().iterator();
                while (it.hasNext()) {
                    Header h = it.next();
                    if (h.day <= retire) {
                        it.remove();
                        long c4 = h.code << 2;
                        st.dropPartIn(h.kg, c4);
                        st.dropPartIn(h.kg, c4 + 1);
                        st.dropPartIn(h.kg, c4 + 2);
                    } else {
                        minLiveDay = Math.min(minLiveDay, h.day);
                    }
                }
                byChannel.clear();
                java.util.Arrays.fill(byCk, null);
                for (Header h : byCode.values()) {
                    index(h);
                }
            }
        }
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
        st.snapshot();
        epoch++;
    }

    @Override
    public void endInput() {
        emitDirty();
    }
}
