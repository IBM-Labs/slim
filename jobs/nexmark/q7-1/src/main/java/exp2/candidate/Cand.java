// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** A candidate bid for window end {@code wend}: kind 0 = a bid inside [wend - 10 s, wend), kind 1 = a bid at t == wend. */
public final class Cand {
    public long wend;
    public int kind;
    public long auction;
    public long bidder;
    public long price;
    public long t;
    public String extra;

    public Cand() {}

    Cand(long wend, int kind, long auction, long bidder, long price, long t, String extra) {
        this.wend = wend;
        this.kind = kind;
        this.auction = auction;
        this.bidder = bidder;
        this.price = price;
        this.t = t;
        this.extra = extra;
    }
}
