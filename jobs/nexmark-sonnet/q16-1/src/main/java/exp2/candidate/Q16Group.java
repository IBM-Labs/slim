// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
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
import java.util.Arrays;
import java.util.HashMap;

/**
 * q16 group operator (keyed by channel): per (channel, day) the Stage-3 summary on the heap, checkpointed through
 * OwnedState. Upserts are emitted for changed keys on every watermark, before every barrier and at end of input.
 * A (channel, day) is evicted once the watermark reaches the end of its day; a later record of it stops the job.
 */
public final class Q16Group extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<Bid16, RowData>, BoundedOneInput {

    private static final long DAY_MS = 86_400_000L;
    private static final long N_MASK = (1L << 40) - 1;
    private static final long RETIRED = -1;

    static final int BLK = 256;

    /** Distinct ids in an append log (id, band mask) with an open-addressing position table. */
    static final class IdSet {
        long[] ids = new long[8];
        byte[] masks = new byte[8];
        int size;
        int[] tab = new int[16];
        /** [0] ids with any band, [1..3] ids with band 0..2 */
        final int[] cnt = new int[4];
        int markedBlock = -1;
        int markedEpoch = -1;

        static int hash(long id) {
            return (int) ((id * 0x9E3779B97F4A7C15L) >>> 32);
        }

        /** Position of id, or -1. */
        int find(long id) {
            int m = tab.length - 1;
            int i = hash(id) & m;
            while (true) {
                int p = tab[i];
                if (p == 0) {
                    return -1;
                }
                if (ids[p - 1] == id) {
                    return p - 1;
                }
                i = (i + 1) & m;
            }
        }

        /** Adds (id, band); returns the position if the set changed (new id: size-1) else -1; sets newId. */
        boolean newId;

        int add(long id, int band) {
            int bit = 1 << band;
            int m = tab.length - 1;
            int i = hash(id) & m;
            while (true) {
                int p = tab[i];
                if (p == 0) {
                    break;
                }
                if (ids[p - 1] == id) {
                    int old = masks[p - 1];
                    if ((old & bit) == 0) {
                        masks[p - 1] = (byte) (old | bit);
                        cnt[1 + band]++;
                        newId = false;
                        return p - 1;
                    }
                    return -1;
                }
                i = (i + 1) & m;
            }
            if (size == ids.length) {
                ids = Arrays.copyOf(ids, size * 2);
                masks = Arrays.copyOf(masks, size * 2);
            }
            ids[size] = id;
            masks[size] = (byte) bit;
            tab[i] = ++size;
            cnt[0]++;
            cnt[1 + band]++;
            if (size * 2 > tab.length) {
                rehash(tab.length * 2);
            }
            newId = true;
            return size - 1;
        }

        void rehash(int n) {
            tab = new int[n];
            int m = n - 1;
            for (int j = 0; j < size; j++) {
                int i = hash(ids[j]) & m;
                while (tab[i] != 0) {
                    i = (i + 1) & m;
                }
                tab[i] = j + 1;
            }
        }

        int mask(long id) {
            int p = find(id);
            return p < 0 ? 0 : masks[p];
        }

        void ensure(int n) {
            if (n > ids.length) {
                int c = Math.max(n, ids.length * 2);
                ids = Arrays.copyOf(ids, c);
                masks = Arrays.copyOf(masks, c);
            }
        }

        long[] pend;
        int npend;

        void finishRestore() {
            rebuild();
            for (int j = 0; j < npend; j += 2) {
                for (int b = 0; b < 3; b++) {
                    if ((pend[j + 1] & (1 << b)) != 0) {
                        add(pend[j], b);
                    }
                }
            }
            pend = null;
            npend = 0;
        }

        /** After a restore: rebuild table and counters from the log. */
        void rebuild() {
            int n = 16;
            while (n < size * 2 + 2) {
                n *= 2;
            }
            rehash(n);
            Arrays.fill(cnt, 0);
            for (int j = 0; j < size; j++) {
                int mk = masks[j];
                cnt[0]++;
                for (int b = 0; b < 3; b++) {
                    if ((mk & (1 << b)) != 0) {
                        cnt[1 + b]++;
                    }
                }
            }
        }
    }

    static final class DayKey {
        final Chan ch;
        final int day;
        final String dayStr;
        int maxMin = -1;
        final long[] bids = new long[3];
        final IdSet bidders = new IdSet();
        final IdSet auctions = new IdSet();
        boolean dirty;

        DayKey(Chan ch, int day) {
            this.ch = ch;
            this.day = day;
            this.dayStr = LocalDate.ofEpochDay(day).toString();
        }
    }

    static final class Chan {
        final long n;
        final int kg;
        String name;
        DayKey[] days = new DayKey[0];
        int[] retired = new int[0];

        Chan(long n, int kg) {
            this.n = n;
            this.kg = kg;
        }

        DayKey find(int day) {
            for (DayKey d : days) {
                if (d.day == day) {
                    return d;
                }
            }
            return null;
        }

        boolean isRetired(int day) {
            for (int r : retired) {
                if (r == day) {
                    return true;
                }
            }
            return false;
        }
    }

    private transient int start;
    private transient OwnedState st;
    /** per local key group */
    private transient HashMap<Long, Chan>[] byName;
    private transient ArrayList<Chan>[] byN;
    private transient ArrayList<DayKey> dirtyList;
    private transient long nextEvict;

    @Override
    @SuppressWarnings("unchecked")
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        KeyGroupRange range = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
            getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks(),
            getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        start = range.getStartKeyGroup();
        int ng = range.getNumberOfKeyGroups();
        byName = new HashMap[ng];
        byN = new ArrayList[ng];
        for (int i = 0; i < ng; i++) {
            byName[i] = new HashMap<>();
            byN[i] = new ArrayList<>();
        }
        dirtyList = new ArrayList<>();
        nextEvict = Long.MAX_VALUE;
        st = OwnedState.create(this, "q16", new OwnedState.Codec() {
            @Override
            public boolean write(int kg, long part, long id, DataOutputView out) throws IOException {
                if (part == RETIRED) {
                    Chan c = chan(kg, id >>> 16);
                    return c != null && c.isRetired((int) (id & 0xffff));
                }
                Chan c = chan(kg, part >>> 19);
                if (c == null) {
                    return false;
                }
                DayKey d = c.find((int) ((part >>> 3) & 0xffff));
                if (d == null) {
                    return false;
                }
                int kind = (int) (part & 7);
                if (kind >= 3) {
                    int mu = (kind == 3 ? d.bidders : d.auctions).mask(id);
                    if (mu == 0) {
                        return false;
                    }
                    out.writeByte(mu);
                    return true;
                }
                if (kind != 0) {
                    IdSet set = kind == 1 ? d.bidders : d.auctions;
                    int base = (int) id * BLK;
                    int n = Math.min(BLK, set.size - base);
                    if (n <= 0) {
                        return false;
                    }
                    boolean small = true;
                    for (int i = 0; i < n; i++) {
                        long v = set.ids[base + i];
                        small &= v >= 0 && v <= Integer.MAX_VALUE;
                    }
                    out.writeInt(small ? n : -n);
                    for (int i = 0; i < n; i++) {
                        if (small) {
                            out.writeInt((int) set.ids[base + i]);
                        } else {
                            out.writeLong(set.ids[base + i]);
                        }
                        out.writeByte(set.masks[base + i]);
                    }
                    return true;
                }
                switch (0) {
                    case 0:
                        out.writeInt(d.maxMin);
                        out.writeLong(d.bids[0]);
                        out.writeLong(d.bids[1]);
                        out.writeLong(d.bids[2]);
                        return true;
                    default:
                        return false;
                }
            }

            @Override
            public void read(int kg, long part, long id, DataInputView in) throws IOException {
                if (part == RETIRED) {
                    Chan c = chanOrNew(kg, id >>> 16);
                    c.retired = Arrays.copyOf(c.retired, c.retired.length + 1);
                    c.retired[c.retired.length - 1] = (int) (id & 0xffff);
                    return;
                }
                Chan c = chanOrNew(kg, part >>> 19);
                int day = (int) ((part >>> 3) & 0xffff);
                DayKey d = c.find(day);
                if (d == null) {
                    d = newDay(c, day);
                }
                int kind = (int) (part & 7);
                if (kind >= 3) {
                    IdSet set = kind == 3 ? d.bidders : d.auctions;
                    if (set.pend == null) {
                        set.pend = new long[16];
                    } else if (set.npend + 2 > set.pend.length) {
                        set.pend = Arrays.copyOf(set.pend, set.pend.length * 2);
                    }
                    set.pend[set.npend++] = id;
                    set.pend[set.npend++] = in.readByte();
                    return;
                }
                if (kind != 0) {
                    IdSet set = kind == 1 ? d.bidders : d.auctions;
                    int base = (int) id * BLK;
                    int n = in.readInt();
                    boolean small = n > 0;
                    n = Math.abs(n);
                    set.ensure(base + n);
                    for (int i = 0; i < n; i++) {
                        set.ids[base + i] = small ? in.readInt() : in.readLong();
                        set.masks[base + i] = in.readByte();
                    }
                    set.size = Math.max(set.size, base + n);
                    return;
                }
                switch (0) {
                    case 0:
                        d.maxMin = in.readInt();
                        d.bids[0] = in.readLong();
                        d.bids[1] = in.readLong();
                        d.bids[2] = in.readLong();
                        break;
                    default:
                        break;
                }
            }
        });
        for (int i = 0; i < ng; i++) {
            for (Chan c : byN[i]) {
                if (c != null) {
                    for (DayKey d : c.days) {
                        d.bidders.finishRestore();
                        d.auctions.finishRestore();
                    }
                    c.name = st.string(((long) (start + i) << 40) | c.n);
                    byName[i].put(Bid16.key(c.name), c);
                }
            }
        }
    }

    private Chan chan(int kg, long n) {
        ArrayList<Chan> l = byN[kg - start];
        return n < l.size() ? l.get((int) n) : null;
    }

    private Chan chanOrNew(int kg, long n) {
        ArrayList<Chan> l = byN[kg - start];
        while (l.size() <= n) {
            l.add(null);
        }
        Chan c = l.get((int) n);
        if (c == null) {
            c = new Chan(n, kg);
            l.set((int) n, c);
        }
        return c;
    }

    private DayKey newDay(Chan c, int day) {
        DayKey d = new DayKey(c, day);
        c.days = Arrays.copyOf(c.days, c.days.length + 1);
        c.days[c.days.length - 1] = d;
        nextEvict = Math.min(nextEvict, ((long) day + 1) * DAY_MS);
        return d;
    }

    @Override
    public void processElement(StreamRecord<Bid16> record) {
        Bid16 b = record.getValue();
        int kg = st.currentKeyGroup();
        int li = kg - start;
        Chan c = byName[li].get(b.chKey);
        if (c == null) {
            if (b.channel == null) {
                throw new IllegalStateException("channel name missing for key " + b.chKey);
            }
            long n = st.code(b.channel) & N_MASK;
            c = chanOrNew(kg, n);
            c.name = b.channel;
            byName[li].put(b.chKey, c);
        }
        DayKey d = c.find(b.day);
        if (d == null) {
            if (c.retired.length > 0 && c.isRetired(b.day)) {
                throw new IllegalStateException("guard: bounded_disorder_4s: record for channel " + c.name + " day "
                    + LocalDate.ofEpochDay(b.day) + " arrived after the key was evicted (watermark "
                    + currentWatermark + ")");
            }
            d = newDay(c, b.day);
        }
        long part = ((c.n << 16 | b.day) << 3);
        if (b.minute > d.maxMin) {
            d.maxMin = b.minute;
        }
        d.bids[b.band]++;
        mark(d.bidders, b.bidder, b.band, part | 1);
        mark(d.auctions, b.auction, b.band, part | 2);
        if (!d.dirty) {
            d.dirty = true;
            dirtyList.add(d);
        }
    }

    private int epoch;

    private void mark(IdSet set, long id, int band, long part) {
        int p = set.add(id, band);
        if (p < 0) {
            return;
        }
        int blk = p / BLK;
        if (blk == set.markedBlock && set.markedEpoch == epoch) {
            return;
        }
        if (set.newId) {
            set.markedBlock = blk;
            set.markedEpoch = epoch;
            st.changed(part, blk);
        } else {
            st.changed(part + 2, id);
        }
    }

    private long currentWatermark = Long.MIN_VALUE;

    private void flush() {
        if (dirtyList.isEmpty()) {
            return;
        }
        for (DayKey d : dirtyList) {
            d.dirty = false;
            st.changedIn(d.ch.kg, (d.ch.n << 16 | d.day) << 3, 0);
            Object[] f = new Object[15];
            f[0] = StringData.fromString(d.ch.name);
            f[1] = StringData.fromString(d.dayStr);
            int m = d.maxMin;
            f[2] = StringData.fromString(new String(new char[] {(char) ('0' + m / 600), (char) ('0' + m / 60 % 10), ':',
                (char) ('0' + m % 60 / 10), (char) ('0' + m % 10)}));
            f[3] = d.bids[0] + d.bids[1] + d.bids[2];
            f[4] = d.bids[0];
            f[5] = d.bids[1];
            f[6] = d.bids[2];
            for (int k = 0; k < 4; k++) {
                f[7 + k] = (long) d.bidders.cnt[k];
                f[11 + k] = (long) d.auctions.cnt[k];
            }
            output.collect(new StreamRecord<>(GenericRowData.of(f)));
        }
        dirtyList.clear();
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        currentWatermark = mark.getTimestamp();
        flush();
        if (currentWatermark >= nextEvict) {
            evict(currentWatermark);
        }
        super.processWatermark(mark);
    }

    private void evict(long wm) {
        long next = Long.MAX_VALUE;
        for (int i = 0; i < byN.length; i++) {
            int kg = start + i;
            for (Chan c : byN[i]) {
                if (c == null || c.days.length == 0) {
                    continue;
                }
                ArrayList<DayKey> keep = null;
                boolean any = false;
                for (DayKey d : c.days) {
                    long end = ((long) d.day + 1) * DAY_MS;
                    if (wm >= end) {
                        any = true;
                    }
                }
                if (!any) {
                    for (DayKey d : c.days) {
                        next = Math.min(next, ((long) d.day + 1) * DAY_MS);
                    }
                    continue;
                }
                keep = new ArrayList<>();
                for (DayKey d : c.days) {
                    long end = ((long) d.day + 1) * DAY_MS;
                    if (wm >= end) {
                        c.retired = Arrays.copyOf(c.retired, c.retired.length + 1);
                        c.retired[c.retired.length - 1] = d.day;
                        long part = (c.n << 16 | d.day) << 3;
                        st.changedIn(kg, RETIRED, c.n << 16 | d.day);
                        st.changedIn(kg, part, 0);
                        st.dropPartIn(kg, part | 1);
                        st.dropPartIn(kg, part | 2);
                        st.dropPartIn(kg, part | 3);
                        st.dropPartIn(kg, part | 4);
                    } else {
                        keep.add(d);
                        next = Math.min(next, end);
                    }
                }
                c.days = keep.toArray(new DayKey[0]);
            }
        }
        nextEvict = next;
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flush();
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
        flush();
    }
}
