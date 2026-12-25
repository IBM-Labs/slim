// This file was generated with the assistance of AI Tool [Claude Code] (an ablation rung of a SLIM job).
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
