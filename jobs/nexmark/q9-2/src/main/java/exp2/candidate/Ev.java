// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.serialization.SerializerConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;

import java.io.IOException;

/**
 * Projected record shipped through the shuffle: an auction or a bid, primitive fields only. For an auction,
 * {@code blob} packs itemName, description and extra (each: int length, -1 for null, then UTF-8 bytes); for a bid it
 * is the bid's extra (null for null). Serialized by a hand-written serializer (no row or field headers).
 */
public final class Ev {
    public int kind;
    public long id, t, expires, price, bidder, initialBid, reserve, seller, category;
    public byte[] blob;

    public static final TypeInformation<Ev> TYPE = new Info();

    static final class Info extends TypeInformation<Ev> {
        @Override public boolean isBasicType() { return false; }
        @Override public boolean isTupleType() { return false; }
        @Override public int getArity() { return 1; }
        @Override public int getTotalFields() { return 1; }
        @Override public Class<Ev> getTypeClass() { return Ev.class; }
        @Override public boolean isKeyType() { return false; }
        @Override public TypeSerializer<Ev> createSerializer(SerializerConfig c) { return Ser.INSTANCE; }
        @Override public String toString() { return "Ev"; }
        @Override public boolean equals(Object o) { return o instanceof Info; }
        @Override public int hashCode() { return 7; }
        @Override public boolean canEqual(Object o) { return o instanceof Info; }
    }

    public static final class Ser extends TypeSerializer<Ev> {
        static final Ser INSTANCE = new Ser();

        @Override public boolean isImmutableType() { return false; }
        @Override public TypeSerializer<Ev> duplicate() { return this; }
        @Override public Ev createInstance() { return new Ev(); }
        @Override public int getLength() { return -1; }

        @Override
        public Ev copy(Ev f) {
            return copy(f, new Ev());
        }

        @Override
        public Ev copy(Ev f, Ev r) {
            r.kind = f.kind;
            r.id = f.id;
            r.t = f.t;
            r.expires = f.expires;
            r.price = f.price;
            r.bidder = f.bidder;
            r.initialBid = f.initialBid;
            r.reserve = f.reserve;
            r.seller = f.seller;
            r.category = f.category;
            r.blob = f.blob == null ? null : f.blob.clone();
            return r;
        }

        @Override
        public void serialize(Ev e, DataOutputView out) throws IOException {
            out.writeByte(e.kind);
            out.writeLong(e.id);
            out.writeLong(e.t);
            if (e.kind == Plumbing.AUCTION) {
                out.writeLong(e.expires);
                out.writeLong(e.initialBid);
                out.writeLong(e.reserve);
                out.writeLong(e.seller);
                out.writeLong(e.category);
            } else {
                out.writeLong(e.price);
                out.writeLong(e.bidder);
            }
            if (e.blob == null) {
                out.writeInt(-1);
            } else {
                out.writeInt(e.blob.length);
                out.write(e.blob);
            }
        }

        @Override
        public Ev deserialize(DataInputView in) throws IOException {
            return deserialize(new Ev(), in);
        }

        @Override
        public Ev deserialize(Ev e, DataInputView in) throws IOException {
            e.kind = in.readByte();
            e.id = in.readLong();
            e.t = in.readLong();
            if (e.kind == Plumbing.AUCTION) {
                e.expires = in.readLong();
                e.initialBid = in.readLong();
                e.reserve = in.readLong();
                e.seller = in.readLong();
                e.category = in.readLong();
                e.price = 0;
                e.bidder = 0;
            } else {
                e.price = in.readLong();
                e.bidder = in.readLong();
            }
            int n = in.readInt();
            if (n < 0) {
                e.blob = null;
            } else {
                byte[] b = new byte[n];
                in.readFully(b);
                e.blob = b; // always a fresh array: the operator may keep it
            }
            return e;
        }

        @Override
        public void copy(DataInputView in, DataOutputView out) throws IOException {
            serialize(deserialize(in), out);
        }

        @Override public boolean equals(Object o) { return o instanceof Ser; }
        @Override public int hashCode() { return 11; }

        @Override
        public TypeSerializerSnapshot<Ev> snapshotConfiguration() {
            return new Snap();
        }
    }

    public static final class Snap extends SimpleTypeSerializerSnapshot<Ev> {
        public Snap() {
            super(() -> Ser.INSTANCE);
        }
    }
}
