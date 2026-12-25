// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Sonnet 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.TypeSerializerSingleton;
import org.apache.flink.api.common.serialization.SerializerConfig;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;

import java.io.IOException;

/** Hand-written serializer for {@link Bid16}: no reflection. */
public final class Bid16Ser extends TypeSerializerSingleton<Bid16> {
    private static final long serialVersionUID = 1L;
    public static final Bid16Ser INSTANCE = new Bid16Ser();

    @Override public boolean isImmutableType() { return false; }
    @Override public Bid16 createInstance() { return new Bid16(); }

    @Override
    public Bid16 copy(Bid16 f) { return copy(f, new Bid16()); }

    @Override
    public Bid16 copy(Bid16 f, Bid16 r) {
        r.chKey = f.chKey; r.channel = f.channel; r.day = f.day; r.minute = f.minute;
        r.band = f.band; r.bidder = f.bidder; r.auction = f.auction;
        return r;
    }

    @Override public int getLength() { return -1; }

    @Override
    public void serialize(Bid16 b, DataOutputView t) throws IOException {
        t.writeLong(b.chKey);
        t.writeByte(b.band | (b.channel != null ? 4 : 0));
        t.writeInt(b.day);
        t.writeShort(b.minute);
        t.writeLong(b.bidder);
        t.writeLong(b.auction);
        if (b.channel != null) {
            t.writeUTF(b.channel);
        }
    }

    @Override
    public Bid16 deserialize(DataInputView s) throws IOException { return deserialize(new Bid16(), s); }

    @Override
    public Bid16 deserialize(Bid16 r, DataInputView s) throws IOException {
        r.chKey = s.readLong();
        int f = s.readByte();
        r.band = f & 3;
        r.day = s.readInt();
        r.minute = s.readShort();
        r.bidder = s.readLong();
        r.auction = s.readLong();
        r.channel = (f & 4) != 0 ? s.readUTF() : null;
        return r;
    }

    @Override
    public void copy(DataInputView s, DataOutputView t) throws IOException {
        t.writeLong(s.readLong());
        int f = s.readByte();
        t.writeByte(f);
        t.writeInt(s.readInt());
        t.writeShort(s.readShort());
        t.writeLong(s.readLong());
        t.writeLong(s.readLong());
        if ((f & 4) != 0) {
            t.writeUTF(s.readUTF());
        }
    }

    @Override
    public org.apache.flink.api.common.typeutils.TypeSerializerSnapshot<Bid16> snapshotConfiguration() {
        return new Snap();
    }

    public static final class Snap
        extends org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot<Bid16> {
        public Snap() { super(() -> INSTANCE); }
    }

    public static final class Info extends TypeInformation<Bid16> {
        private static final long serialVersionUID = 1L;
        @Override public boolean isBasicType() { return false; }
        @Override public boolean isTupleType() { return false; }
        @Override public int getArity() { return 1; }
        @Override public int getTotalFields() { return 1; }
        @Override public Class<Bid16> getTypeClass() { return Bid16.class; }
        @Override public boolean isKeyType() { return false; }
        @Override public TypeSerializer<Bid16> createSerializer(SerializerConfig c) { return INSTANCE; }
        @Override public String toString() { return "Bid16Info"; }
        @Override public boolean equals(Object o) { return o instanceof Info; }
        @Override public int hashCode() { return 17; }
        @Override public boolean canEqual(Object o) { return o instanceof Info; }
    }
}
