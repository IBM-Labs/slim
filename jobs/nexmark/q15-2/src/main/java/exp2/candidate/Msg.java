// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Message between the stages: kind 0/1 = (bidder/auction id, 4-bit filter mask);
 *  4/5 = a batch of bidder/auction (id << 4 | mask) of bucket id (v); 2 = bid counter deltas (v[0..3]);
 *  3 = per-day deltas of all 12 output columns (v[0..11]). */
public class Msg {
    public long day;
    public long id;
    public int kind;
    public int mask;
    public long[] v;

    public Msg() {}

    static Msg ids(int kind, long day, long id, int mask) {
        Msg m = new Msg();
        m.kind = kind;
        m.day = day;
        m.id = id;
        m.mask = mask;
        return m;
    }

    static Msg counts(int kind, long day, long[] v) {
        Msg m = new Msg();
        m.kind = kind;
        m.day = day;
        m.v = v;
        return m;
    }

    static final long DAY_MS = 86_400_000L;
    static final long DENSE_BASE = 1001;

    /** Page number of a dense id, or -1 if the id is outside the dense range (fallback map). */
    static long page(long id) {
        long x = id - DENSE_BASE;
        return (x >= 0 && x < (1L << 31)) ? (x >>> 12) : -1;
    }

    static int bucket(long id) {
        long p = page(id);
        return (int) ((p >= 0 ? p : (id >>> 12)) & 63);
    }

    /** keyBy key of the distinct stage. */
    static long distinctKey(Msg m) {
        if (m.kind >= 4) {
            return m.day * 128 + (m.kind - 4) * 64 + m.id;
        }
        if (m.kind >= 2) {
            return m.day * 128 + 127;
        }
        return m.day * 128 + m.kind * 64 + bucket(m.id);
    }

    /** Last millisecond of a day: once the watermark reaches it, the day is closed. */
    static long dayEnd(long day) {
        return (day + 1) * DAY_MS - 1;
    }
}
