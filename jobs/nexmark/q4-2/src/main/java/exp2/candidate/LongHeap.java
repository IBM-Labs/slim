// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Binary min-heap of (time, id) pairs, ordered by time. */
final class LongHeap {
    private long[] t = new long[1024], id = new long[1024];
    private int n;

    void push(long time, long key) {
        if (n == t.length) {
            t = java.util.Arrays.copyOf(t, n * 2);
            id = java.util.Arrays.copyOf(id, n * 2);
        }
        int i = n++;
        while (i > 0) {
            int p = (i - 1) >>> 1;
            if (t[p] <= time) {
                break;
            }
            t[i] = t[p];
            id[i] = id[p];
            i = p;
        }
        t[i] = time;
        id[i] = key;
    }

    boolean nonEmpty() {
        return n > 0;
    }

    long topTime() {
        return t[0];
    }

    long topId() {
        return id[0];
    }

    void pop() {
        long lt = t[--n], li = id[n];
        int i = 0;
        while (true) {
            int c = 2 * i + 1;
            if (c >= n) {
                break;
            }
            if (c + 1 < n && t[c + 1] < t[c]) {
                c++;
            }
            if (t[c] >= lt) {
                break;
            }
            t[i] = t[c];
            id[i] = id[c];
            i = c;
        }
        t[i] = lt;
        id[i] = li;
    }
}
