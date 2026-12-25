// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing long -> long map (linear probing, no deletion; cleared as a whole). */
final class LongLongMap {
    private static final long EMPTY = Long.MIN_VALUE;
    long[] keys;
    long[] vals;
    int size;
    private int mask;

    LongLongMap(int capacity) {
        int c = Integer.highestOneBit(Math.max(16, capacity) * 2 - 1);
        keys = new long[c];
        vals = new long[c];
        java.util.Arrays.fill(keys, EMPTY);
        mask = c - 1;
    }

    private static int hash(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    void add(long k, long d) {
        int i = hash(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) { vals[i] += d; return; }
            if (kk == EMPTY) {
                keys[i] = k; vals[i] = d;
                if (++size * 2 > keys.length) grow();
                return;
            }
            i = (i + 1) & mask;
        }
    }

    /** Value of k, or EMPTY_VALUE (-1) if absent. */
    long get(long k) {
        int i = hash(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) return vals[i];
            if (kk == EMPTY) return -1;
            i = (i + 1) & mask;
        }
    }

    boolean isEmptyKey(int slot) {
        return keys[slot] == EMPTY;
    }

    void clear() {
        if (size == 0) return;
        java.util.Arrays.fill(keys, EMPTY);
        size = 0;
    }

    private void grow() {
        long[] ok = keys, ov = vals;
        int c = ok.length * 2;
        keys = new long[c];
        vals = new long[c];
        java.util.Arrays.fill(keys, EMPTY);
        mask = c - 1;
        size = 0;
        for (int i = 0; i < ok.length; i++) {
            if (ok[i] != EMPTY) add(ok[i], ov[i]);
        }
    }
}
