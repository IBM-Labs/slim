// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/**
 * Open-addressing long -> (long value, byte tag, int epoch) map, linear probing, backward-shift deletion. The epoch
 * is the checkpoint interval in which the entry was last written, so that an entry created and removed within one
 * interval never needs an OwnedState mark. Key Long.MIN_VALUE is kept aside.
 */
final class EpochMap {
    private static final long EMPTY = Long.MIN_VALUE;
    static final int MIN_SLOT = -2;
    private long[] keys;
    private long[] vals;
    private byte[] tags;
    private int[] eps;
    private int mask;
    private int size;
    private boolean hasMin;
    private long minVal;
    private byte minTag;
    private int minEp;

    EpochMap(int cap) {
        int c = Integer.highestOneBit(Math.max(16, cap) * 2 - 1);
        alloc(c);
    }

    private void alloc(int c) {
        keys = new long[c];
        vals = new long[c];
        tags = new byte[c];
        eps = new int[c];
        java.util.Arrays.fill(keys, EMPTY);
        mask = c - 1;
    }

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    /** Slot of k, or -1. */
    int find(long k) {
        if (k == EMPTY) return hasMin ? MIN_SLOT : -1;
        int i = mix(k) & mask;
        while (true) {
            long x = keys[i];
            if (x == k) return i;
            if (x == EMPTY) return -1;
            i = (i + 1) & mask;
        }
    }

    long val(int s) { return s == MIN_SLOT ? minVal : vals[s]; }

    byte tag(int s) { return s == MIN_SLOT ? minTag : tags[s]; }

    int ep(int s) { return s == MIN_SLOT ? minEp : eps[s]; }

    void set(int s, long v, int ep) {
        if (s == MIN_SLOT) { minVal = v; minEp = ep; } else { vals[s] = v; eps[s] = ep; }
    }

    void setEp(int s, int ep) {
        if (s == MIN_SLOT) minEp = ep; else eps[s] = ep;
    }

    /** Inserts or overwrites; returns the slot (valid until the next insert). */
    int put(long k, long v, byte tag, int ep) {
        if (k == EMPTY) { hasMin = true; minVal = v; minTag = tag; minEp = ep; return MIN_SLOT; }
        int i = mix(k) & mask;
        while (true) {
            long x = keys[i];
            if (x == k) { vals[i] = v; tags[i] = tag; eps[i] = ep; return i; }
            if (x == EMPTY) break;
            i = (i + 1) & mask;
        }
        keys[i] = k;
        vals[i] = v;
        tags[i] = tag;
        eps[i] = ep;
        if (++size * 2 > keys.length) { grow(); return find(k); }
        return i;
    }

    void removeAt(int slot) {
        if (slot == MIN_SLOT) { hasMin = false; return; }
        int i = slot;
        size--;
        while (true) {
            keys[i] = EMPTY;
            int j = i;
            while (true) {
                j = (j + 1) & mask;
                long k = keys[j];
                if (k == EMPTY) return;
                int home = mix(k) & mask;
                if (i <= j ? (home <= i || home > j) : (home <= i && home > j)) {
                    keys[i] = k;
                    vals[i] = vals[j];
                    tags[i] = tags[j];
                    eps[i] = eps[j];
                    i = j;
                    break;
                }
            }
        }
    }

    private void grow() {
        long[] ok = keys, ov = vals;
        byte[] ot = tags;
        int[] oe = eps;
        alloc(ok.length * 2);
        size = 0;
        for (int i = 0; i < ok.length; i++) {
            if (ok[i] != EMPTY) put(ok[i], ov[i], ot[i], oe[i]);
        }
    }
}
