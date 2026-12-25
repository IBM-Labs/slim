// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import java.util.ArrayList;

/**
 * Append-only byte arena: records live in 16 MB chunks, addressed by {@code chunk << 24 | offset}. A record never
 * spans chunks. Holds the category-10 rows (kept forever) without one heap object per row.
 */
final class Arena {
    static final int BITS = 24, SIZE = 1 << BITS;
    final ArrayList<byte[]> chunks = new ArrayList<>();
    private byte[] cur;
    private int pos = SIZE;

    /** Reserves n bytes; returns the address. Use {@link #chunk} and {@link #offset} to write them. */
    long alloc(int n) {
        if (n > SIZE) throw new IllegalArgumentException("record of " + n + " bytes");
        if (pos + n > SIZE) {
            cur = new byte[SIZE];
            chunks.add(cur);
            pos = 0;
        }
        long a = ((long) (chunks.size() - 1) << BITS) | pos;
        pos += n;
        return a;
    }

    byte[] chunk(long a) {
        return chunks.get((int) (a >>> BITS));
    }

    static int offset(long a) {
        return (int) (a & (SIZE - 1));
    }
}
