// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing long -> long map (linear probing, backward-shift deletion). Key Long.MIN_VALUE is reserved. */
final class LongLongMap {
    private static final long EMPTY = Long.MIN_VALUE;
    private long[] keys;
    private long[] vals;
    private int mask;
    private int size;

    LongLongMap(int capPow2) {
        keys = new long[capPow2];
        vals = new long[capPow2];
        java.util.Arrays.fill(keys, EMPTY);
        mask = capPow2 - 1;
    }

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    private int find(long k) {
        int i = mix(k) & mask;
        while (true) {
            long x = keys[i];
            if (x == k) return i;
            if (x == EMPTY) return -1 - i;
            i = (i + 1) & mask;
        }
    }

    boolean contains(long k) {
        return find(k) >= 0;
    }

    /** Value of k, or dflt. */
    long get(long k, long dflt) {
        int i = find(k);
        return i >= 0 ? vals[i] : dflt;
    }

    void put(long k, long v) {
        int i = find(k);
        if (i >= 0) {
            vals[i] = v;
            return;
        }
        i = -1 - i;
        keys[i] = k;
        vals[i] = v;
        if (++size * 2 > keys.length) grow();
    }

    /** Removes k; returns true if it was present. */
    boolean remove(long k) {
        int i = find(k);
        if (i < 0) return false;
        size--;
        int j = i;
        while (true) {
            j = (j + 1) & mask;
            long x = keys[j];
            if (x == EMPTY) break;
            int home = mix(x) & mask;
            // move x to i if its home is not cyclically in (i, j]
            if (((j - home) & mask) >= ((j - i) & mask)) {
                keys[i] = x;
                vals[i] = vals[j];
                i = j;
            }
        }
        keys[i] = EMPTY;
        return true;
    }

    private void grow() {
        long[] ok = keys, ov = vals;
        keys = new long[ok.length * 2];
        vals = new long[ok.length * 2];
        java.util.Arrays.fill(keys, EMPTY);
        mask = keys.length - 1;
        size = 0;
        for (int i = 0; i < ok.length; i++) {
            if (ok[i] != EMPTY) put(ok[i], ov[i]);
        }
    }
}
