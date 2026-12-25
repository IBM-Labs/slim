// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing long -> object map (linear probing, backward-shift deletion). */
final class LongMap<V> {
    private long[] keys = new long[1 << 12];
    private Object[] vals = new Object[1 << 12];
    private int size, mask = (1 << 12) - 1;

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    int size() { return size; }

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

    void put(long k, V val) {
        if (size * 2 >= mask) grow();
        int i = mix(k) & mask;
        while (vals[i] != null) {
            if (keys[i] == k) { vals[i] = val; return; }
            i = (i + 1) & mask;
        }
        keys[i] = k; vals[i] = val; size++;
    }

    void remove(long k) {
        int i = mix(k) & mask;
        while (true) {
            if (vals[i] == null) return;
            if (keys[i] == k) break;
            i = (i + 1) & mask;
        }
        vals[i] = null; size--;
        int j = i;
        while (true) {
            j = (j + 1) & mask;
            if (vals[j] == null) return;
            int h = mix(keys[j]) & mask;
            boolean move = (j > i) ? (h <= i || h > j) : (h <= i && h > j);
            if (move) { keys[i] = keys[j]; vals[i] = vals[j]; vals[j] = null; i = j; }
        }
    }

    @SuppressWarnings("unchecked")
    private void grow() {
        long[] ok = keys; Object[] ov = vals;
        keys = new long[ok.length * 2]; vals = new Object[ok.length * 2]; mask = keys.length - 1; size = 0;
        for (int i = 0; i < ok.length; i++) if (ov[i] != null) put(ok[i], (V) ov[i]);
    }
}
