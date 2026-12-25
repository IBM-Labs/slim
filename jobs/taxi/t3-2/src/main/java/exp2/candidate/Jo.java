// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** A join result (pu_zone, day, do_zone), nulls flagged. */
public final class Jo {
    public long pu;
    public boolean puNull;
    public long day;
    public boolean dayNull;
    public long doZone;
    public boolean doNull;

    public Jo() {}

    long groupKey() {
        long k = (puNull ? 0x5bd1e995L : pu * 0x9E3779B97F4A7C15L) ^ (dayNull ? 0x27d4eb2fL : day * 0xC2B2AE3D27D4EB4FL);
        return k ^ (k >>> 29);
    }
}
