// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing long -> Object map (linear probing, backward-shift deletion). */
final class LongMap<V> {
    private long[] keys;
    private Object[] vals;
    private int size, mask;

    LongMap(int cap) {
        int c = Integer.highestOneBit(Math.max(4, cap) - 1) << 1;
        keys = new long[c];
        vals = new Object[c];
        mask = c - 1;
    }

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    @SuppressWarnings("unchecked")
    V get(long k) {
        int i = mix(k) & mask;
        while (true) {
            Object v = vals[i];
            if (v == null) return null;
            if (keys[i] == k) return (V) v;
            i = (i + 1) & mask;
        }
    }

    void put(long k, V v) {
        int i = mix(k) & mask;
        while (vals[i] != null) {
            if (keys[i] == k) { vals[i] = v; return; }
            i = (i + 1) & mask;
        }
        keys[i] = k;
        vals[i] = v;
        if (++size * 2 > mask) grow();
    }

    void remove(long k) {
        int i = mix(k) & mask;
        while (true) {
            if (vals[i] == null) return;
            if (keys[i] == k) break;
            i = (i + 1) & mask;
        }
        vals[i] = null;
        size--;
        int j = i;
        while (true) {
            j = (j + 1) & mask;
            if (vals[j] == null) return;
            int h = mix(keys[j]) & mask;
            if (((j - h) & mask) >= ((j - i) & mask)) {
                keys[i] = keys[j];
                vals[i] = vals[j];
                vals[j] = null;
                i = j;
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void grow() {
        long[] ok = keys;
        Object[] ov = vals;
        keys = new long[ok.length * 2];
        vals = new Object[ok.length * 2];
        mask = keys.length - 1;
        size = 0;
        for (int i = 0; i < ok.length; i++) {
            if (ov[i] != null) put(ok[i], (V) ov[i]);
        }
    }
}
