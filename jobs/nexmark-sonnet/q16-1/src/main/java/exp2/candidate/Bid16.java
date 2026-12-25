// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

/** A bid projected to what q16's summary keeps. Public fields and a no-arg constructor: Flink's POJO serializer. */
public final class Bid16 {
    /** The channel's 64-bit key (the shuffle key). */
    public long chKey;
    /** The channel's name, sent with the first record of the channel from each source subtask, else null. */
    public String channel;
    public int day;
    public int minute;
    public int band;
    public long bidder;
    public long auction;

    public Bid16() {}

    static long key(String s) {
        long h = 0xcbf29ce484222325L;
        for (int i = 0; i < s.length(); i++) {
            h = (h ^ s.charAt(i)) * 0x100000001b3L;
        }
        h ^= h >>> 29;
        h *= 0xbf58476d1ce4e5b9L;
        return h ^ (h >>> 32);
    }
}
