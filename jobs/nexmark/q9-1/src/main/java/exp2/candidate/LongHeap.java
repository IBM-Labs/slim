// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.Arrays;

/** Binary min-heap of (time, id) pairs in two primitive arrays. */
final class LongHeap {
    private long[] t = new long[1024], v = new long[1024];
    private int n;

    int size() { return n; }
    long minTime() { return t[0]; }
    long minId() { return v[0]; }

    void push(long time, long id) {
        if (n == t.length) { t = Arrays.copyOf(t, n * 2); v = Arrays.copyOf(v, n * 2); }
        int i = n++;
        while (i > 0) {
            int p = (i - 1) >>> 1;
            if (t[p] <= time) break;
            t[i] = t[p]; v[i] = v[p]; i = p;
        }
        t[i] = time; v[i] = id;
    }

    void pop() {
        long time = t[--n], id = v[n];
        int i = 0;
        while (true) {
            int c = 2 * i + 1;
            if (c >= n) break;
            if (c + 1 < n && t[c + 1] < t[c]) c++;
            if (t[c] >= time) break;
            t[i] = t[c]; v[i] = v[c]; i = c;
        }
        if (n > 0) { t[i] = time; v[i] = id; }
    }
}
