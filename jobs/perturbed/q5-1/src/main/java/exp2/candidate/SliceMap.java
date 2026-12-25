// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.Arrays;

/** Open-addressing map (slice, auction) -> count; count 0 marks an empty slot. */
final class SliceMap {
    long[] sl;
    long[] au;
    int[] cnt;
    int size;
    private int mask;

    SliceMap(int cap) {
        alloc(Integer.highestOneBit(Math.max(4, cap) - 1) << 1);
    }

    private void alloc(int cap) {
        sl = new long[cap];
        au = new long[cap];
        cnt = new int[cap];
        mask = cap - 1;
        size = 0;
    }

    private static int hash(long s, long a) {
        long h = (a ^ (s * 0x9E3779B97F4A7C15L)) * 0xC2B2AE3D27D4EB4FL;
        return (int) (h ^ (h >>> 29));
    }

    void add(long s, long a, int d) {
        int i = hash(s, a) & mask;
        while (cnt[i] != 0) {
            if (au[i] == a && sl[i] == s) {
                cnt[i] += d;
                return;
            }
            i = (i + 1) & mask;
        }
        sl[i] = s;
        au[i] = a;
        cnt[i] = d;
        if (++size * 2 > cnt.length) {
            grow();
        }
    }

    int get(long s, long a) {
        int i = hash(s, a) & mask;
        while (cnt[i] != 0) {
            if (au[i] == a && sl[i] == s) {
                return cnt[i];
            }
            i = (i + 1) & mask;
        }
        return 0;
    }

    private void grow() {
        long[] os = sl, oa = au;
        int[] oc = cnt;
        alloc(oc.length * 2);
        for (int i = 0; i < oc.length; i++) {
            if (oc[i] != 0) {
                add(os[i], oa[i], oc[i]);
            }
        }
    }

    /** Removes every entry with slice <= maxDead; returns the removed slices (distinct, unordered). */
    long[] removeUpTo(long maxDead) {
        long[] dead = new long[0];
        boolean any = false;
        for (int i = 0; i < cnt.length; i++) {
            if (cnt[i] != 0 && sl[i] <= maxDead) {
                any = true;
                break;
            }
        }
        if (!any) {
            return dead;
        }
        long[] os = sl, oa = au;
        int[] oc = cnt;
        alloc(oc.length);
        for (int i = 0; i < oc.length; i++) {
            if (oc[i] == 0) {
                continue;
            }
            if (os[i] <= maxDead) {
                boolean seen = false;
                for (long d : dead) {
                    if (d == os[i]) {
                        seen = true;
                        break;
                    }
                }
                if (!seen) {
                    dead = Arrays.copyOf(dead, dead.length + 1);
                    dead[dead.length - 1] = os[i];
                }
            } else {
                add(os[i], oa[i], oc[i]);
            }
        }
        return dead;
    }

    void clear() {
        if (size > 0) {
            Arrays.fill(cnt, 0);
            size = 0;
        }
    }
}
