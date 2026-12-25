// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing map long -> int (load <= 0.5). Key Long.MIN_VALUE is reserved as empty. */
final class LongIntMap {
    static final long EMPTY = Long.MIN_VALUE;
    long[] keys;
    int[] vals;
    int size;
    int mask;

    LongIntMap(int cap) {
        int c = Integer.highestOneBit(Math.max(16, cap) - 1) << 1;
        keys = new long[c];
        java.util.Arrays.fill(keys, EMPTY);
        vals = new int[c];
        mask = c - 1;
    }

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    int get(long k) {
        int i = mix(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) return vals[i];
            if (kk == EMPTY) return 0;
            i = (i + 1) & mask;
        }
    }

    boolean contains(long k) {
        int i = mix(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) return true;
            if (kk == EMPTY) return false;
            i = (i + 1) & mask;
        }
    }

    void add(long k, int d) {
        int i = mix(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) { vals[i] += d; return; }
            if (kk == EMPTY) {
                keys[i] = k;
                vals[i] = d;
                if (++size * 2 > keys.length) grow();
                return;
            }
            i = (i + 1) & mask;
        }
    }

    /** Adds d to k's count and returns k's slot (valid until the next grow or clear). */
    int addSlot(long k, int d) {
        int i = mix(k) & mask;
        while (true) {
            long kk = keys[i];
            if (kk == k) { vals[i] += d; return i; }
            if (kk == EMPTY) {
                keys[i] = k;
                vals[i] = d;
                if (++size * 2 > keys.length) {
                    grow();
                    return -1;
                }
                return i;
            }
            i = (i + 1) & mask;
        }
    }

    private void grow() {
        long[] ok = keys;
        int[] ov = vals;
        int c = ok.length * 2;
        keys = new long[c];
        java.util.Arrays.fill(keys, EMPTY);
        vals = new int[c];
        mask = c - 1;
        size = 0;
        for (int j = 0; j < ok.length; j++) {
            if (ok[j] != EMPTY) add(ok[j], ov[j]);
        }
    }

    void clear() {
        if (size == 0) return;
        java.util.Arrays.fill(keys, EMPTY);
        size = 0;
    }
}
