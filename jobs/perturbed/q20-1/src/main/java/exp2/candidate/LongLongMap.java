// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing map long -> non-negative long (linear probing, insert only); -1 when absent. Key 0 held aside. */
final class LongLongMap {
    private long[] keys, vals;
    private int mask, size, limit;
    private long zero = -1;

    LongLongMap(int capacity) {
        int c = Integer.highestOneBit(Math.max(16, capacity) * 2 - 1);
        keys = new long[c];
        vals = new long[c];
        mask = c - 1;
        limit = (int) (c * 0.6);
    }

    private static int mix(long k) {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        return (int) k;
    }

    long get(long k) {
        if (k == 0) return zero;
        int i = mix(k) & mask;
        long[] ks = keys;
        while (true) {
            long x = ks[i];
            if (x == k) return vals[i];
            if (x == 0) return -1;
            i = (i + 1) & mask;
        }
    }

    void put(long k, long v) {
        if (k == 0) {
            zero = v;
            return;
        }
        int i = mix(k) & mask;
        while (true) {
            long x = keys[i];
            if (x == k) {
                vals[i] = v;
                return;
            }
            if (x == 0) break;
            i = (i + 1) & mask;
        }
        keys[i] = k;
        vals[i] = v;
        if (++size > limit) grow();
    }

    private void grow() {
        long[] ok = keys, ov = vals;
        int c = ok.length * 2;
        keys = new long[c];
        vals = new long[c];
        mask = c - 1;
        limit = (int) (c * 0.6);
        for (int i = 0; i < ok.length; i++) {
            long x = ok[i];
            if (x != 0) {
                int j = mix(x) & mask;
                while (keys[j] != 0) j = (j + 1) & mask;
                keys[j] = x;
                vals[j] = ov[i];
            }
        }
    }
}
