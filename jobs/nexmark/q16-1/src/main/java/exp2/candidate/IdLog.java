// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/**
 * Distinct ids of one (key, kind) with their 4-bit rank masks, in insertion order (ids[], masks[]), indexed by an
 * open-addressing table of positions. Snapshot pages are the insertion blocks of 64 ids (Stage 4): block b holds
 * positions [64 b, 64 b + 64).
 */
final class IdLog {
    static final int BLOCK_SHIFT = 6, BLOCK = 1 << BLOCK_SHIFT;
    long[] ids = new long[8];
    byte[] masks = new byte[8];
    int len;
    /** slot i: tab[2i] = id, tab[2i+1] = mask (bits 32..35) and position + 1 (low 32 bits); 0 = empty */
    private long[] tab = new long[32];
    /** 64 - log2(slots) */
    private int tabShift = 60;
    /** position of the id of the last or() */
    int last;
    /** count of ids in tab */
    private int tn;
    /**
     * Dense index (Stage 4's dense layout for hot keys): position + 1 of id in chunk dense[id >>> CB][id & CM], built
     * once the key holds DENSE_AT ids; ids outside [0, DMAX) stay in tab.
     */
    private int[][] dense;
    static final int CB = 12, CM = (1 << CB) - 1, DENSE_AT = 1 << 17;
    static final long DMAX = 1L << 31;
    /** snapshot epoch and block last marked changed */
    long markEpoch = -1;
    int markBlock = -1;

    private static long hash(long id) {
        return id * 0x9E3779B97F4A7C15L;
    }

    /** ORs add into id's mask (inserting it if new); returns the bits that were new; sets last. */
    int or(long id, int add) {
        if (dense != null && id >= 0 && id < DMAX) {
            int top = (int) (id >>> CB), lo = (int) id & CM;
            int[] c;
            if (top < dense.length && (c = dense[top]) != null) {
                int q = c[lo];
                if (q != 0) {
                    int p = q - 1;
                    last = p;
                    int was = masks[p];
                    int fresh = add & ~was;
                    if (fresh != 0) {
                        masks[p] = (byte) (was | add);
                    }
                    return fresh;
                }
            } else {
                c = chunk(top);
            }
            int p = append(id, add);
            c[lo] = p + 1;
            last = p;
            return add;
        }
        long[] t = tab;
        int mask = (t.length >>> 1) - 1;
        int i = (int) (hash(id) >>> tabShift);
        while (true) {
            long v = t[2 * i + 1];
            if (v == 0) {
                int p = append(id, add);
                t[2 * i] = id;
                t[2 * i + 1] = ((long) add << 32) | (p + 1);
                tn++;
                last = p;
                if (dense == null && len >= DENSE_AT) {
                    toDense();
                } else if (tn * 10 > (t.length >>> 1) * 6) {
                    grow();
                }
                return add;
            }
            if (t[2 * i] == id) {
                int p = (int) v - 1;
                last = p;
                int was = (int) (v >>> 32);
                int fresh = add & ~was;
                if (fresh != 0) {
                    t[2 * i + 1] = v | ((long) add << 32);
                    masks[p] = (byte) (was | add);
                }
                return fresh;
            }
            i = (i + 1) & mask;
        }
    }

    private int[] chunk(int top) {
        if (top >= dense.length) {
            int n = dense.length;
            while (n <= top) {
                n <<= 1;
            }
            dense = java.util.Arrays.copyOf(dense, n);
        }
        int[] c = dense[top];
        if (c == null) {
            c = dense[top] = new int[1 << CB];
        }
        return c;
    }

    private void toDense() {
        dense = new int[64][];
        tab = new long[32];
        tn = 0;
        rehashAll();
    }

    private int append(long id, int m) {
        if (len == ids.length) {
            ids = java.util.Arrays.copyOf(ids, len * 2);
            masks = java.util.Arrays.copyOf(masks, len * 2);
        }
        ids[len] = id;
        masks[len] = (byte) m;
        return len++;
    }

    /** Restore: puts id at position p. */
    void putAt(int p, long id, int m) {
        while (p >= ids.length) {
            ids = java.util.Arrays.copyOf(ids, ids.length * 2);
            masks = java.util.Arrays.copyOf(masks, masks.length * 2);
        }
        ids[p] = id;
        masks[p] = (byte) m;
        if (p >= len) {
            len = p + 1;
        }
    }

    /** Restore: rebuilds the index after all putAt. */
    void reindex() {
        dense = len >= DENSE_AT ? new int[64][] : null;
        tab = new long[32];
        tn = 0;
        rehashAll();
    }

    private void grow() {
        tab = new long[tab.length * 2];
        tn = 0;
        rehashAll();
    }

    /** Puts every position into dense or tab (tab must be empty and tn 0; grows tab as needed). */
    private void rehashAll() {
        int need = len;
        if (dense != null) {
            need = 0;
            for (int p = 0; p < len; p++) {
                long id = ids[p];
                if (id >= 0 && id < DMAX) {
                    chunk((int) (id >>> CB))[(int) id & CM] = p + 1;
                } else {
                    need++;
                }
            }
        }
        int cap = tab.length >>> 1;
        while (need * 10 > cap * 6) {
            cap <<= 1;
        }
        if (cap * 2 != tab.length) {
            tab = new long[cap * 2];
        }
        tabShift = 64 - Integer.numberOfTrailingZeros(cap);
        long[] t = tab;
        int mask = cap - 1;
        for (int p = 0; p < len; p++) {
            long id = ids[p];
            if (dense != null && id >= 0 && id < DMAX) {
                continue;
            }
            tn++;
            int i = (int) (hash(id) >>> tabShift);
            while (t[2 * i + 1] != 0) {
                i = (i + 1) & mask;
            }
            t[2 * i] = id;
            t[2 * i + 1] = ((long) (masks[p] & 0xF) << 32) | (p + 1);
        }
    }
}
