// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/** Projected join input: a category-10 auction (kind 0) or a person (kind 1 = other state, 2..4 = OR/ID/CA). */
public final class J {
    public byte kind;
    /** Join key: the auction's seller or the person's id. */
    public long key;
    /** Auction id (kind 0). */
    public long id;
    /** Name and city as UTF-8 (qualifying persons only, else null). */
    public byte[] name;
    public byte[] city;

    public J() {}
}
