// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.HashMap;

/** Counts of one hour: dense by zone 0..DENSE-1, hash-map fallback for other zones (and the null zone). */
final class Pages {
    final long hour;
    final long[] cnt = new long[T5Job.DENSE];
    final boolean[] dirty = new boolean[T5Job.DENSE];
    /** zone -> {count, dirty (0/1)}. */
    HashMap<Long, long[]> over;
    boolean anyDirty;

    Pages(long hour) {
        this.hour = hour;
    }

    long get(long zone) {
        if (zone >= 0 && zone < T5Job.DENSE) {
            return cnt[(int) zone];
        }
        if (over == null) {
            return 0;
        }
        long[] e = over.get(zone);
        return e == null ? 0 : e[0];
    }

    void add(long zone, long n, boolean markDirty) {
        if (zone >= 0 && zone < T5Job.DENSE) {
            cnt[(int) zone] += n;
            if (markDirty) {
                dirty[(int) zone] = true;
            }
        } else {
            if (over == null) {
                over = new HashMap<>();
            }
            long[] e = over.computeIfAbsent(zone, z -> new long[2]);
            e[0] += n;
            if (markDirty) {
                e[1] = 1;
            }
        }
        if (markDirty) {
            anyDirty = true;
        }
    }

    static String hourString(long hour) {
        java.time.LocalDateTime t = java.time.LocalDateTime.ofEpochSecond(hour * 3600L, 0, java.time.ZoneOffset.UTC);
        StringBuilder sb = new StringBuilder(13);
        pad(sb, t.getYear(), 4).append('-');
        pad(sb, t.getMonthValue(), 2).append('-');
        pad(sb, t.getDayOfMonth(), 2).append(' ');
        pad(sb, t.getHour(), 2);
        return sb.toString();
    }

    private static StringBuilder pad(StringBuilder sb, int v, int w) {
        String s = Integer.toString(v);
        for (int i = s.length(); i < w; i++) {
            sb.append('0');
        }
        return sb.append(s);
    }
}
