// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.Arrays;

/** Open-addressing long -> int map (linear probing, backward-shift deletion). Missing: -1. */
final class LongIntMap {
    private long[] keys;
    private int[] vals;
    private boolean[] used;
    private int size, mask;

    LongIntMap(int cap) {
        int n = Integer.highestOneBit(Math.max(16, cap) * 2 - 1);
        keys = new long[n];
        vals = new int[n];
        used = new boolean[n];
        mask = n - 1;
    }

    private static int hash(long k) {
        k *= 0x9E3779B97F4A7C15L;
        return (int) (k ^ (k >>> 32));
    }

    int get(long k) {
        int i = hash(k) & mask;
        while (used[i]) {
            if (keys[i] == k) {
                return vals[i];
            }
            i = (i + 1) & mask;
        }
        return -1;
    }

    void put(long k, int v) {
        int i = hash(k) & mask;
        while (used[i]) {
            if (keys[i] == k) {
                vals[i] = v;
                return;
            }
            i = (i + 1) & mask;
        }
        used[i] = true;
        keys[i] = k;
        vals[i] = v;
        if (++size * 2 > keys.length) {
            grow();
        }
    }

    int remove(long k) {
        int i = hash(k) & mask;
        while (used[i]) {
            if (keys[i] == k) {
                int v = vals[i];
                int j = i;
                while (true) {
                    j = (j + 1) & mask;
                    if (!used[j]) {
                        break;
                    }
                    int h = hash(keys[j]) & mask;
                    if (i <= j ? (i < h && h <= j) : (i < h || h <= j)) {
                        continue;
                    }
                    keys[i] = keys[j];
                    vals[i] = vals[j];
                    i = j;
                }
                used[i] = false;
                size--;
                return v;
            }
            i = (i + 1) & mask;
        }
        return -1;
    }

    private void grow() {
        long[] ok = keys;
        int[] ov = vals;
        boolean[] ou = used;
        int n = ok.length * 2;
        keys = new long[n];
        vals = new int[n];
        used = new boolean[n];
        mask = n - 1;
        size = 0;
        for (int i = 0; i < ok.length; i++) {
            if (ou[i]) {
                put(ok[i], ov[i]);
            }
        }
    }
}
