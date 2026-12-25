// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** A projected event, or a trip matched before the shuffle: the trip and the few fields t3 needs, as longs. */
public final class Ev {
    public long trip;
    /** pu_zone (pickup, pair) or do_zone (dropoff); 0 if null. */
    public long zone;
    /** Pair only: do_zone; 0 if null. */
    public long zone2;
    /**
     * bit 0: dropoff; bit 1: zone null; bit 2: day null; bit 3: pair (pickup + dropoff); bit 4: zone2 null;
     * bit 5: pair whose dropoff came first;
     * above: epoch day of the pickup's dateTime (meta >> 6).
     */
    public long meta;

    public Ev() {}

    boolean pickup() {
        return (meta & 9) == 0;
    }

    boolean pair() {
        return (meta & 8) != 0;
    }

    boolean zoneNull() {
        return (meta & 2) != 0;
    }

    boolean dayNull() {
        return (meta & 4) != 0;
    }

    boolean zone2Null() {
        return (meta & 16) != 0;
    }

    boolean dropoffFirst() {
        return (meta & 32) != 0;
    }

    long day() {
        return meta >> 6;
    }
}
