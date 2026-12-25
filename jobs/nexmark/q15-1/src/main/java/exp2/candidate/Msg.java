// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/**
 * Pre-filter output for one day: the bid counters c0..c3 summed since the last flush, and a batch of n new
 * (id, mask bits) pairs; kind[i] 0 = bidder, 1 = auction.
 */
public final class Msg {
    public int day;
    public int n;
    public long[] ids;
    public byte[] bits;
    public long c0, c1, c2, c3;

    public Msg() {}
}
