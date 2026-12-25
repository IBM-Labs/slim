// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.Arrays;

/** Primitive heap structures for the winner operator (no boxing, no per-entry objects). */
final class Prim {
    private Prim() {}

    /** Binary min-heap of (key, value) long pairs, ordered by key. */
    static final class PairHeap {
        private long[] k = new long[1024];
        private long[] v = new long[1024];
        private int n;

        boolean isEmpty() {
            return n == 0;
        }

        long peekKey() {
            return k[0];
        }

        long peekValue() {
            return v[0];
        }

        void add(long key, long val) {
            if (n == k.length) {
                k = Arrays.copyOf(k, n * 2);
                v = Arrays.copyOf(v, n * 2);
            }
            int i = n++;
            while (i > 0) {
                int p = (i - 1) >>> 1;
                if (k[p] <= key) {
                    break;
                }
                k[i] = k[p];
                v[i] = v[p];
                i = p;
            }
            k[i] = key;
            v[i] = val;
        }

        /** Removes the minimum. */
        void poll() {
            int last = --n;
            long key = k[last], val = v[last];
            int i = 0;
            int half = last >>> 1;
            while (i < half) {
                int c = 2 * i + 1;
                int r = c + 1;
                if (r < last && k[r] < k[c]) {
                    c = r;
                }
                if (key <= k[c]) {
                    break;
                }
                k[i] = k[c];
                v[i] = v[c];
                i = c;
            }
            if (last > 0) {
                k[i] = key;
                v[i] = val;
            }
        }
    }

    /** Open-addressing long -> object map with backward-shift deletion. Keys must not be Long.MIN_VALUE. */
    static final class LongObjMap<V> {
        private static final long EMPTY = Long.MIN_VALUE;
        private long[] keys;
        private Object[] vals;
        private int size;

        LongObjMap(int cap) {
            keys = new long[cap];
            vals = new Object[cap];
            Arrays.fill(keys, EMPTY);
        }

        private static int mix(long x) {
            long h = x * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        private int slot(long x) {
            int m = keys.length - 1;
            int i = mix(x) & m;
            while (keys[i] != EMPTY && keys[i] != x) {
                i = (i + 1) & m;
            }
            return i;
        }

        @SuppressWarnings("unchecked")
        V get(long x) {
            int i = slot(x);
            return keys[i] == x ? (V) vals[i] : null;
        }

        void put(long x, V val) {
            int i = slot(x);
            if (keys[i] != x) {
                keys[i] = x;
                vals[i] = val;
                if (++size * 2 > keys.length) {
                    grow();
                }
                return;
            }
            vals[i] = val;
        }

        @SuppressWarnings("unchecked")
        V remove(long x) {
            int i = slot(x);
            if (keys[i] != x) {
                return null;
            }
            V old = (V) vals[i];
            size--;
            int m = keys.length - 1;
            int j = i;
            while (true) {
                j = (j + 1) & m;
                if (keys[j] == EMPTY) {
                    break;
                }
                int h = mix(keys[j]) & m;
                // move keys[j] to i if its home h is not in the cyclic range (i, j]
                if (i <= j ? (h <= i || h > j) : (h <= i && h > j)) {
                    keys[i] = keys[j];
                    vals[i] = vals[j];
                    i = j;
                }
            }
            keys[i] = EMPTY;
            vals[i] = null;
            return old;
        }

        private void grow() {
            long[] ok = keys;
            Object[] ov = vals;
            keys = new long[ok.length * 2];
            vals = new Object[ok.length * 2];
            Arrays.fill(keys, EMPTY);
            for (int j = 0; j < ok.length; j++) {
                if (ok[j] != EMPTY) {
                    int i = slot(ok[j]);
                    keys[i] = ok[j];
                    vals[i] = ov[j];
                }
            }
        }
    }
}
