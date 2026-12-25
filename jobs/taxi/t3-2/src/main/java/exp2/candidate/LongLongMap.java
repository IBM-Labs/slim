// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing long -> long map (linear probing, backward-shift deletion). Key Long.MIN_VALUE is reserved. */
final class LongLongMap {
    static final long EMPTY = Long.MIN_VALUE;
    long[] keys;
    long[] vals;
    int size;
    int mask;

    LongLongMap(int cap) {
        int c = Integer.highestOneBit(Math.max(16, cap) - 1) << 1;
        keys = new long[c];
        vals = new long[c];
        java.util.Arrays.fill(keys, EMPTY);
        mask = c - 1;
    }

    private static int h(long k) {
        k *= 0x9E3779B97F4A7C15L;
        return (int) (k ^ (k >>> 32));
    }

    /** Index of k, or -1. */
    int find(long k) {
        int i = h(k) & mask;
        while (true) {
            long x = keys[i];
            if (x == k) return i;
            if (x == EMPTY) return -1;
            i = (i + 1) & mask;
        }
    }

    boolean contains(long k) {
        return find(k) >= 0;
    }

    long get(long k, long dflt) {
        int i = find(k);
        return i < 0 ? dflt : vals[i];
    }

    void put(long k, long v) {
        int i = h(k) & mask;
        while (true) {
            long x = keys[i];
            if (x == k) {
                vals[i] = v;
                return;
            }
            if (x == EMPTY) {
                keys[i] = k;
                vals[i] = v;
                if (++size * 2 > keys.length) grow();
                return;
            }
            i = (i + 1) & mask;
        }
    }

    void remove(long k) {
        int i = find(k);
        if (i < 0) return;
        size--;
        int j = i;
        while (true) {
            j = (j + 1) & mask;
            long x = keys[j];
            if (x == EMPTY) break;
            int home = h(x) & mask;
            // move x to i if home is not in (i, j] cyclically
            if (((j - home) & mask) >= ((j - i) & mask)) {
                keys[i] = x;
                vals[i] = vals[j];
                i = j;
            }
        }
        keys[i] = EMPTY;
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
            if (ok[i] != EMPTY) put(ok[i], ov[i]);
        }
    }
}
