// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing long -> V map (linear probing, backward-shift deletion). Not thread-safe. */
final class LongMap<V> {
    private long[] keys;
    private Object[] vals;
    private int size, mask;

    LongMap(int cap) {
        int n = Integer.highestOneBit(Math.max(16, cap) * 2 - 1);
        keys = new long[n];
        vals = new Object[n];
        mask = n - 1;
    }

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    @SuppressWarnings("unchecked")
    V get(long k) {
        int i = mix(k) & mask;
        Object v;
        while ((v = vals[i]) != null) {
            if (keys[i] == k) {
                return (V) v;
            }
            i = (i + 1) & mask;
        }
        return null;
    }

    void put(long k, V v) {
        int i = mix(k) & mask;
        while (vals[i] != null) {
            if (keys[i] == k) {
                vals[i] = v;
                return;
            }
            i = (i + 1) & mask;
        }
        keys[i] = k;
        vals[i] = v;
        if (++size * 2 > keys.length) {
            grow();
        }
    }

    @SuppressWarnings("unchecked")
    V remove(long k) {
        int i = mix(k) & mask;
        Object v;
        while ((v = vals[i]) != null) {
            if (keys[i] == k) {
                shift(i);
                size--;
                return (V) v;
            }
            i = (i + 1) & mask;
        }
        return null;
    }

    private void shift(int i) {
        int j = i;
        while (true) {
            j = (j + 1) & mask;
            if (vals[j] == null) {
                break;
            }
            int h = mix(keys[j]) & mask;
            if (((j - h) & mask) >= ((j - i) & mask)) {
                keys[i] = keys[j];
                vals[i] = vals[j];
                i = j;
            }
        }
        vals[i] = null;
    }

    private void grow() {
        long[] ok = keys;
        Object[] ov = vals;
        keys = new long[ok.length * 2];
        vals = new Object[ok.length * 2];
        mask = keys.length - 1;
        size = 0;
        for (int i = 0; i < ok.length; i++) {
            if (ov[i] != null) {
                put(ok[i], cast(ov[i]));
            }
        }
    }

    @SuppressWarnings("unchecked")
    private V cast(Object o) {
        return (V) o;
    }

    int size() {
        return size;
    }
}
