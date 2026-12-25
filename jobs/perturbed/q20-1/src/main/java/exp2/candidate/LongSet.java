// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing set of longs (linear probing, insert only). Key 0 is held aside. */
final class LongSet {
    private long[] keys;
    private int mask, size, limit;
    private boolean hasZero;

    LongSet(int capacity) {
        int c = Integer.highestOneBit(Math.max(16, capacity) * 2 - 1);
        keys = new long[c];
        mask = c - 1;
        limit = (int) (c * 0.6);
    }

    private static int mix(long k) {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        return (int) k;
    }

    boolean contains(long k) {
        if (k == 0) return hasZero;
        int i = mix(k) & mask;
        long[] ks = keys;
        while (true) {
            long x = ks[i];
            if (x == k) return true;
            if (x == 0) return false;
            i = (i + 1) & mask;
        }
    }

    void add(long k) {
        if (k == 0) {
            hasZero = true;
            return;
        }
        int i = mix(k) & mask;
        while (true) {
            long x = keys[i];
            if (x == k) return;
            if (x == 0) break;
            i = (i + 1) & mask;
        }
        keys[i] = k;
        if (++size > limit) grow();
    }

    private void grow() {
        long[] ok = keys;
        int c = ok.length * 2;
        keys = new long[c];
        mask = c - 1;
        limit = (int) (c * 0.6);
        for (long x : ok) {
            if (x != 0) {
                int j = mix(x) & mask;
                while (keys[j] != 0) j = (j + 1) & mask;
                keys[j] = x;
            }
        }
    }
}
