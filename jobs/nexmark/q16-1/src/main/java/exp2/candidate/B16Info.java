// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.serialization.SerializerConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.TypeSerializerSingleton;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;

import java.io.IOException;

/** Compact serializer of {@link B16} for the shuffle: one header byte, then fixed-width fields; the channel name only if uncoded. */
final class B16Info extends TypeInformation<B16> {
    @Override public boolean isBasicType() { return false; }
    @Override public boolean isTupleType() { return false; }
    @Override public int getArity() { return 1; }
    @Override public int getTotalFields() { return 1; }
    @Override public Class<B16> getTypeClass() { return B16.class; }
    @Override public boolean isKeyType() { return false; }

    @Override
    public TypeSerializer<B16> createSerializer(SerializerConfig config) {
        return Ser.INSTANCE;
    }

    @Deprecated
    public TypeSerializer<B16> createSerializer(ExecutionConfig config) {
        return Ser.INSTANCE;
    }

    @Override public String toString() { return "B16"; }
    @Override public boolean equals(Object o) { return o instanceof B16Info; }
    @Override public int hashCode() { return 16; }
    @Override public boolean canEqual(Object o) { return o instanceof B16Info; }

    static final class Ser extends TypeSerializerSingleton<B16> {
        static final Ser INSTANCE = new Ser();

        @Override public boolean isImmutableType() { return false; }
        @Override public B16 createInstance() { return new B16(); }

        @Override
        public B16 copy(B16 f) {
            return copy(f, new B16());
        }

        @Override
        public B16 copy(B16 f, B16 t) {
            t.ck = f.ck;
            t.channel = f.channel;
            t.ts = f.ts;
            t.flags = f.flags;
            t.bidder = f.bidder;
            t.auction = f.auction;
            t.n = f.n;
            return t;
        }

        @Override public int getLength() { return -1; }

        /** header: bits 0-3 flags, bit 4 channel name present, bit 5 n != 1 */
        @Override
        public void serialize(B16 r, DataOutputView out) throws IOException {
            int h = (r.flags & 15) | (r.channel != null ? 16 : 0) | (r.n != 1 ? 32 : 0);
            out.writeByte(h);
            out.writeInt(r.ck);
            out.writeLong(r.ts);
            if ((h & 1) != 0) {
                out.writeLong(r.bidder);
            }
            if ((h & 2) != 0) {
                out.writeLong(r.auction);
            }
            if ((h & 32) != 0) {
                out.writeLong(r.n);
            }
            if (r.channel != null) {
                out.writeUTF(r.channel);
            }
        }

        @Override
        public B16 deserialize(DataInputView in) throws IOException {
            return deserialize(new B16(), in);
        }

        @Override
        public B16 deserialize(B16 r, DataInputView in) throws IOException {
            int h = in.readUnsignedByte();
            r.flags = h & 15;
            r.ck = in.readInt();
            r.ts = in.readLong();
            r.bidder = (h & 1) != 0 ? in.readLong() : 0;
            r.auction = (h & 2) != 0 ? in.readLong() : 0;
            r.n = (h & 32) != 0 ? in.readLong() : 1;
            r.channel = (h & 16) != 0 ? in.readUTF() : null;
            return r;
        }

        @Override
        public void copy(DataInputView in, DataOutputView out) throws IOException {
            serialize(deserialize(in), out);
        }

        @Override
        public TypeSerializerSnapshot<B16> snapshotConfiguration() {
            return new Snap();
        }
    }

    public static final class Snap extends SimpleTypeSerializerSnapshot<B16> {
        public Snap() {
            super(() -> Ser.INSTANCE);
        }
    }
}
