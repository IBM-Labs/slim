// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Projected bid: the few fields the q16 summary keeps. flags: bit0 bidder present, bit1 auction present, bits 2-3 rank (0 = null price). */
public final class B16 {
    /** channel code (Chan), or the routing hash (negative) of a channel without a code */
    public int ck;
    /** only for channels without a code, else null */
    public String channel;
    public long ts;
    public int flags;
    public long bidder;
    public long auction;
    /** number of bids this record stands for (pre-aggregated count-only records carry no ids) */
    public long n;

    public B16() {}
}
