// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** A projected bid: auction, price, and the rest of the row encoded once in the pre-filter. */
public final class Bid {
    public long auction;
    public long price;
    public byte[] payload;

    public Bid() {}

    public Bid(long auction, long price, byte[] payload) {
        this.auction = auction;
        this.price = price;
        this.payload = payload;
    }
}
