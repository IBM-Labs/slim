// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing set of longs (linear probing; 0 is stored as a flag). Insert-only. */
final class LongSet {
    private long[] keys;
    private int size, mask;
    private boolean hasZero;

    LongSet(int cap) {
        int c = Integer.highestOneBit(Math.max(4, cap) - 1) << 1;
        keys = new long[c];
        mask = c - 1;
    }

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    boolean contains(long k) {
        if (k == 0) return hasZero;
        int i = mix(k) & mask;
        while (true) {
            long v = keys[i];
            if (v == 0) return false;
            if (v == k) return true;
            i = (i + 1) & mask;
        }
    }

    void add(long k) {
        if (k == 0) { hasZero = true; return; }
        int i = mix(k) & mask;
        while (keys[i] != 0) {
            if (keys[i] == k) return;
            i = (i + 1) & mask;
        }
        keys[i] = k;
        if (++size * 3 > mask * 2) grow();
    }

    private void grow() {
        long[] ok = keys;
        keys = new long[ok.length * 2];
        mask = keys.length - 1;
        size = 0;
        for (long k : ok) {
            if (k != 0) add(k);
        }
    }
}
