// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.Arrays;

/** Open-addressing long -> long map (linear probing). Key Long.MIN_VALUE is reserved as empty. */
final class LongLongMap {
    static final long EMPTY = Long.MIN_VALUE;
    long[] keys;
    long[] vals;
    int size;
    private int mask;

    LongLongMap(int capacity) {
        int c = Integer.highestOneBit(Math.max(16, capacity) - 1) << 1;
        keys = new long[c];
        vals = new long[c];
        Arrays.fill(keys, EMPTY);
        mask = c - 1;
    }

    private static int hash(long k) {
        k *= 0x9E3779B97F4A7C15L;
        return (int) (k ^ (k >>> 32));
    }

    long add(long k, long d) {
        int i = hash(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) {
                return vals[i] += d;
            }
            if (kk == EMPTY) {
                keys[i] = k;
                vals[i] = d;
                if (++size * 2 > keys.length) {
                    grow();
                }
                return d;
            }
            i = (i + 1) & mask;
        }
    }

    /** Value of k, or -1 when absent (counts are positive). */
    long get(long k) {
        int i = hash(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) {
                return vals[i];
            }
            if (kk == EMPTY) {
                return -1;
            }
            i = (i + 1) & mask;
        }
    }

    void clear() {
        if (size > 0) {
            Arrays.fill(keys, EMPTY);
            size = 0;
        }
    }

    private void grow() {
        long[] ok = keys, ov = vals;
        int c = ok.length * 2;
        keys = new long[c];
        vals = new long[c];
        Arrays.fill(keys, EMPTY);
        mask = c - 1;
        size = 0;
        for (int i = 0; i < ok.length; i++) {
            if (ok[i] != EMPTY) {
                add(ok[i], ov[i]);
            }
        }
    }
}
