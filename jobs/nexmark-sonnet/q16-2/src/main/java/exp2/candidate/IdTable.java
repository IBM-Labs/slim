// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing id -> mask table; an entry is the packed long (id << 4 | mask), 0 = empty (masks are never 0). */
final class IdTable {
    static final int CHUNK = 64;
    long[] t = new long[16];
    int n;
    /** append-only log of (id << 4 | fresh mask bits), the unit of checkpointing (chunks of CHUNK entries) */
    long[] log = new long[CHUNK];
    int logN;

    void append(long e) {
        if (logN == log.length) {
            log = java.util.Arrays.copyOf(log, log.length * 2);
        }
        log[logN++] = e;
    }

    /** restore: puts a chunk of the log back and rebuilds the table */
    void restoreChunk(int chunk, long[] es, int cnt) {
        int from = chunk * CHUNK;
        if (from + cnt > log.length) {
            log = java.util.Arrays.copyOf(log, Math.max(log.length * 2, from + CHUNK));
        }
        System.arraycopy(es, 0, log, from, cnt);
        logN = Math.max(logN, from + cnt);
        for (int i = 0; i < cnt; i++) {
            or(es[i] >>> 4, (int) (es[i] & 15));
        }
    }

    private static int slot(long id, int m) {
        long h = (id >>> 3) * 0x9E3779B97F4A7C15L;
        return ((int) (h >>> 40) << 3 | (int) (id & 7)) & m;
    }

    int get(long id) {
        int m = t.length - 1;
        for (int i = slot(id, m); ; i = (i + 1) & m) {
            long e = t[i];
            if (e == 0) {
                return 0;
            }
            if ((e >>> 4) == id) {
                return (int) (e & 15);
            }
        }
    }

    /** ORs mask into the id's entry; returns the previous mask (0 = new). */
    int or(long id, int mask) {
        long[] a = t;
        int m = a.length - 1;
        for (int i = slot(id, m); ; i = (i + 1) & m) {
            long e = a[i];
            if (e == 0) {
                a[i] = (id << 4) | mask;
                if (++n * 2 > a.length) {
                    grow();
                }
                return 0;
            }
            if ((e >>> 4) == id) {
                int old = (int) (e & 15);
                if ((old | mask) != old) {
                    a[i] = e | mask;
                }
                return old;
            }
        }
    }

    private void grow() {
        long[] old = t;
        long[] a = new long[old.length * 2];
        int m = a.length - 1;
        for (long e : old) {
            if (e != 0) {
                int i = slot(e >>> 4, m);
                while (a[i] != 0) {
                    i = (i + 1) & m;
                }
                a[i] = e;
            }
        }
        t = a;
    }

    void clear() {
        if (n > 0) {
            java.util.Arrays.fill(t, 0L);
            n = 0;
        }
    }

    long[] entries() {
        long[] r = new long[n];
        int k = 0;
        for (long e : t) {
            if (e != 0) {
                r[k++] = e;
            }
        }
        return r;
    }
}
