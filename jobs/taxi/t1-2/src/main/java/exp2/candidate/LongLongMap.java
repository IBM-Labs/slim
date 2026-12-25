// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.Arrays;

/** Open-addressing long -> long map (linear probing, backward-shift deletion). Key Long.MIN_VALUE is reserved. */
final class LongLongMap {
    private static final long EMPTY = Long.MIN_VALUE;
    private long[] keys;
    private long[] vals;
    private int mask, size;

    LongLongMap(int cap) {
        int c = Integer.highestOneBit(Math.max(16, cap) - 1) << 1;
        keys = new long[c];
        vals = new long[c];
        Arrays.fill(keys, EMPTY);
        mask = c - 1;
    }

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    int size() {
        return size;
    }

    /** Index of k, or -1. */
    int find(long k) {
        int i = mix(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) return i;
            if (kk == EMPTY) return -1;
            i = (i + 1) & mask;
        }
    }

    long valAt(int i) {
        return vals[i];
    }

    void put(long k, long v) {
        int i = mix(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) {
                vals[i] = v;
                return;
            }
            if (kk == EMPTY) break;
            i = (i + 1) & mask;
        }
        keys[i] = k;
        vals[i] = v;
        if (++size * 2 > keys.length) grow();
    }

    void removeAt(int i) {
        size--;
        int j = i;
        while (true) {
            j = (j + 1) & mask;
            long kk = keys[j];
            if (kk == EMPTY) break;
            int h = mix(kk) & mask;
            // move kk to i if its home h is not cyclically in (i, j]
            if (((j - h) & mask) >= ((j - i) & mask)) {
                keys[i] = kk;
                vals[i] = vals[j];
                i = j;
            }
        }
        keys[i] = EMPTY;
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
            if (ok[i] != EMPTY) put(ok[i], ov[i]);
        }
    }
}
