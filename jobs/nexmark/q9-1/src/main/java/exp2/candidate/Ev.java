// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Projected auction or bid (persons are dropped before the shuffle). POJO: Flink serializes it field by field. */
public class Ev implements java.io.Serializable {
    public boolean auction;
    /** Auction id (auction) or bid.auction (bid). */
    public long id;
    /** dateTime (both sides). */
    public long dt;
    /** Auction: expires. Bid: price. */
    public long x;
    /** Bid: bidder. */
    public long bidder;
    /** Auction: initialBid, reserve, seller, category (nullable). */
    public Long initialBid, reserve, seller, category;
    /** Auction: itemName, description, extra as UTF-8. Bid: extra in s3. */
    public byte[] s1, s2, s3;

    public Ev() {}
}
