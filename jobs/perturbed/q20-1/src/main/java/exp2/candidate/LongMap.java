// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.Arrays;

/** Open-addressing long -> Object map (linear probing, backward-shift deletion). Key 0 is held aside. */
final class LongMap<V> {
    private long[] keys;
    private Object[] vals;
    private int mask, size, limit;
    private boolean hasZero;
    private Object zeroVal;

    LongMap(int capacity) {
        int c = Integer.highestOneBit(Math.max(16, capacity) * 2 - 1);
        keys = new long[c];
        vals = new Object[c];
        mask = c - 1;
        limit = (int) (c * 0.6);
    }

    private static int mix(long k) {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        return (int) k;
    }

    @SuppressWarnings("unchecked")
    V get(long k) {
        if (k == 0) return hasZero ? (V) zeroVal : null;
        int i = mix(k) & mask;
        long[] ks = keys;
        while (true) {
            long x = ks[i];
            if (x == k) return (V) vals[i];
            if (x == 0) return null;
            i = (i + 1) & mask;
        }
    }

    void put(long k, V v) {
        if (k == 0) {
            if (!hasZero) size++;
            hasZero = true;
            zeroVal = v;
            return;
        }
        int i = mix(k) & mask;
        while (true) {
            long x = keys[i];
            if (x == k) { vals[i] = v; return; }
            if (x == 0) break;
            i = (i + 1) & mask;
        }
        keys[i] = k;
        vals[i] = v;
        if (++size > limit) grow();
    }

    void remove(long k) {
        if (k == 0) {
            if (hasZero) size--;
            hasZero = false;
            zeroVal = null;
            return;
        }
        int i = mix(k) & mask;
        while (true) {
            long x = keys[i];
            if (x == 0) return;
            if (x == k) break;
            i = (i + 1) & mask;
        }
        size--;
        int j = i;
        while (true) {
            j = (j + 1) & mask;
            long x = keys[j];
            if (x == 0) break;
            int h = mix(x) & mask;
            // move x back to i if its home h is not cyclically in (i, j]
            if (i <= j ? (h <= i || h > j) : (h <= i && h > j)) {
                keys[i] = x;
                vals[i] = vals[j];
                i = j;
            }
        }
        keys[i] = 0;
        vals[i] = null;
    }

    private void grow() {
        long[] ok = keys;
        Object[] ov = vals;
        int c = ok.length * 2;
        keys = new long[c];
        vals = new Object[c];
        mask = c - 1;
        limit = (int) (c * 0.6);
        size = hasZero ? 1 : 0;
        for (int i = 0; i < ok.length; i++) {
            if (ok[i] != 0) {
                int j = mix(ok[i]) & mask;
                while (keys[j] != 0) j = (j + 1) & mask;
                keys[j] = ok[i];
                vals[j] = ov[i];
                size++;
            }
        }
        Arrays.fill(ok, 0);
    }
}
