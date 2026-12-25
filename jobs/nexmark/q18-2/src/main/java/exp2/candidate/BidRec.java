// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** A bid projected to the fields q18 keeps; chUrl = channel + '\0' + url, extra as UTF-8 bytes. */
public final class BidRec {
    public long auction;
    public long bidder;
    public long price;
    public long dateTime;
    public String chUrl;
    public byte[] extra;
    public int extraLen;

    public BidRec() {}

    static long key(long bidder, long auction) {
        long h = bidder * 0x9E3779B97F4A7C15L + auction;
        return h ^ (h >>> 31);
    }
}
