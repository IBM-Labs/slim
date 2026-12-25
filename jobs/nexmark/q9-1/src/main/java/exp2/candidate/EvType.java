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

/** Type information for {@link Ev} with a hand-written serializer (one flag byte, primitives, raw UTF-8 bytes). */
public final class EvType extends TypeInformation<Ev> {
    @Override public boolean isBasicType() { return false; }
    @Override public boolean isTupleType() { return false; }
    @Override public int getArity() { return 1; }
    @Override public int getTotalFields() { return 1; }
    @Override public Class<Ev> getTypeClass() { return Ev.class; }
    @Override public boolean isKeyType() { return false; }
    @Override public TypeSerializer<Ev> createSerializer(SerializerConfig config) { return new Ser(); }
    @Override public String toString() { return "EvType"; }
    @Override public boolean equals(Object o) { return o instanceof EvType; }
    @Override public int hashCode() { return 31; }
    @Override public boolean canEqual(Object o) { return o instanceof EvType; }

    public static final class Ser extends TypeSerializer<Ev> {
        @Override public boolean isImmutableType() { return false; }
        @Override public TypeSerializer<Ev> duplicate() { return this; }
        @Override public Ev createInstance() { return new Ev(); }
        @Override public int getLength() { return -1; }

        @Override
        public Ev copy(Ev f) {
            return copy(f, new Ev());
        }

        @Override
        public Ev copy(Ev f, Ev t) {
            t.auction = f.auction; t.id = f.id; t.dt = f.dt; t.x = f.x; t.bidder = f.bidder;
            t.initialBid = f.initialBid; t.reserve = f.reserve; t.seller = f.seller; t.category = f.category;
            t.s1 = f.s1 == null ? null : f.s1.clone();
            t.s2 = f.s2 == null ? null : f.s2.clone();
            t.s3 = f.s3 == null ? null : f.s3.clone();
            return t;
        }

        @Override
        public void serialize(Ev e, DataOutputView o) throws IOException {
            if (e.auction) {
                int fl = 1 | (e.initialBid != null ? 2 : 0) | (e.reserve != null ? 4 : 0)
                    | (e.seller != null ? 8 : 0) | (e.category != null ? 16 : 0);
                o.writeByte(fl);
                o.writeLong(e.id); o.writeLong(e.dt); o.writeLong(e.x);
                if (e.initialBid != null) o.writeLong(e.initialBid);
                if (e.reserve != null) o.writeLong(e.reserve);
                if (e.seller != null) o.writeLong(e.seller);
                if (e.category != null) o.writeLong(e.category);
                str(e.s1, o); str(e.s2, o); str(e.s3, o);
            } else {
                o.writeByte(0);
                o.writeLong(e.id); o.writeLong(e.dt); o.writeLong(e.x); o.writeLong(e.bidder);
                str(e.s3, o);
            }
        }

        @Override
        public Ev deserialize(DataInputView i) throws IOException {
            return deserialize(new Ev(), i);
        }

        @Override
        public Ev deserialize(Ev e, DataInputView i) throws IOException {
            int fl = i.readByte();
            e.id = i.readLong(); e.dt = i.readLong(); e.x = i.readLong();
            if ((fl & 1) != 0) {
                e.auction = true;
                e.bidder = 0;
                e.initialBid = (fl & 2) != 0 ? i.readLong() : null;
                e.reserve = (fl & 4) != 0 ? i.readLong() : null;
                e.seller = (fl & 8) != 0 ? i.readLong() : null;
                e.category = (fl & 16) != 0 ? i.readLong() : null;
                e.s1 = str(i); e.s2 = str(i); e.s3 = str(i);
            } else {
                e.auction = false;
                e.bidder = i.readLong();
                e.initialBid = e.reserve = e.seller = e.category = null;
                e.s1 = e.s2 = null;
                e.s3 = str(i);
            }
            return e;
        }

        @Override
        public void copy(DataInputView i, DataOutputView o) throws IOException {
            serialize(deserialize(i), o);
        }

        private static void str(byte[] b, DataOutputView o) throws IOException {
            if (b == null) {
                o.writeInt(-1);
            } else {
                o.writeInt(b.length);
                o.write(b);
            }
        }

        private static byte[] str(DataInputView i) throws IOException {
            int n = i.readInt();
            if (n < 0) return null;
            byte[] b = new byte[n];
            i.readFully(b);
            return b;
        }

        @Override public boolean equals(Object o) { return o instanceof Ser; }
        @Override public int hashCode() { return 37; }
        @Override public TypeSerializerSnapshot<Ev> snapshotConfiguration() { return new Snap(); }
    }

    public static final class Snap extends SimpleTypeSerializerSnapshot<Ev> {
        public Snap() { super(Ser::new); }
    }
}
