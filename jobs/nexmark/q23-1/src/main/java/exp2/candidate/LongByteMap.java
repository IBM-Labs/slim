// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Open-addressing map from long keys to a non-zero byte (0 = absent), linear probing, power-of-two capacity. */
final class LongByteMap {
    private long[] keys;
    private byte[] vals;
    private int size, mask;

    LongByteMap(int cap) {
        int c = Integer.highestOneBit(Math.max(16, cap) - 1) << 1;
        keys = new long[c];
        vals = new byte[c];
        mask = c - 1;
    }

    private static int mix(long k) {
        long h = k * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    byte get(long k) {
        int i = mix(k) & mask;
        while (vals[i] != 0) {
            if (keys[i] == k) {
                return vals[i];
            }
            i = (i + 1) & mask;
        }
        return 0;
    }

    void put(long k, byte v) {
        int i = mix(k) & mask;
        while (vals[i] != 0) {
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

    private void grow() {
        long[] ok = keys;
        byte[] ov = vals;
        keys = new long[ok.length * 2];
        vals = new byte[ok.length * 2];
        mask = keys.length - 1;
        size = 0;
        for (int j = 0; j < ok.length; j++) {
            if (ov[j] != 0) {
                put(ok[j], ov[j]);
            }
        }
    }
}
