// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.Arrays;

/** Open-addressing long -> int map (linear probing; keys != Long.MIN_VALUE). */
final class LongIntMap {
    static final long EMPTY = Long.MIN_VALUE;
    long[] keys;
    int[] vals;
    int size;
    private int mask;

    LongIntMap(int cap) {
        int n = Integer.highestOneBit(Math.max(16, cap) - 1) << 1;
        keys = new long[n];
        Arrays.fill(keys, EMPTY);
        vals = new int[n];
        mask = n - 1;
    }

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    int add(long k, int d) {
        int i = mix(k) & mask;
        while (true) {
            long c = keys[i];
            if (c == k) {
                return vals[i] += d;
            }
            if (c == EMPTY) {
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

    void put(long k, int v) {
        int i = mix(k) & mask;
        while (true) {
            long c = keys[i];
            if (c == k) {
                vals[i] = v;
                return;
            }
            if (c == EMPTY) {
                keys[i] = k;
                vals[i] = v;
                if (++size * 2 > keys.length) {
                    grow();
                }
                return;
            }
            i = (i + 1) & mask;
        }
    }

    /** The value of k, or 0 if absent. */
    int get(long k) {
        int i = mix(k) & mask;
        while (true) {
            long c = keys[i];
            if (c == k) {
                return vals[i];
            }
            if (c == EMPTY) {
                return 0;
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
        long[] ok = keys;
        int[] ov = vals;
        int n = ok.length * 2;
        keys = new long[n];
        Arrays.fill(keys, EMPTY);
        vals = new int[n];
        mask = n - 1;
        size = 0;
        for (int i = 0; i < ok.length; i++) {
            if (ok[i] != EMPTY) {
                put(ok[i], ov[i]);
            }
        }
    }
}
