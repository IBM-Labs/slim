// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.serialization.SerializerConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.table.data.StringData;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * The flat projection crossing the shuffle: kind, id (auction id), l1..l5, three strings. Bid: bidder, price,
 * dateTime; channel, url, extra. Category-10 auction: initialBid, reserve, dateTime, expires, seller; itemName,
 * description, extra. Other auction: id only. The sender sets the strings as {@link StringData} ({@code s1..s3}),
 * the receiver gets them as UTF-8 {@code byte[]} ({@code b1..b3}, fresh arrays per record).
 */
public final class Rec {
    int kind;
    long id, l1, l2, l3, l4, l5;
    transient StringData s1, s2, s3;
    byte[] b1, b2, b3;

    /** Type information with the compact serializer below. */
    public static final class Info extends TypeInformation<Rec> {
        @Override public boolean isBasicType() { return false; }
        @Override public boolean isTupleType() { return false; }
        @Override public int getArity() { return 1; }
        @Override public int getTotalFields() { return 1; }
        @Override public Class<Rec> getTypeClass() { return Rec.class; }
        @Override public boolean isKeyType() { return false; }
        @Override public TypeSerializer<Rec> createSerializer(SerializerConfig config) { return new Ser(); }
        @Override public String toString() { return "Rec"; }
        @Override public boolean equals(Object o) { return o instanceof Info; }
        @Override public int hashCode() { return Info.class.hashCode(); }
        @Override public boolean canEqual(Object o) { return o instanceof Info; }
    }

    /** Writes only the fields of the record's kind; strings as length (or -1) and UTF-8 bytes. */
    public static final class Ser extends TypeSerializer<Rec> {
        @Override public TypeSerializer<Rec> duplicate() { return new Ser(); }
        @Override public boolean equals(Object o) { return o instanceof Ser; }
        @Override public int hashCode() { return Ser.class.hashCode(); }

        @Override public boolean isImmutableType() { return false; }
        @Override public Rec createInstance() { return new Rec(); }

        @Override
        public Rec copy(Rec f) {
            return copy(f, new Rec());
        }

        @Override
        public Rec copy(Rec f, Rec t) {
            t.kind = f.kind;
            t.id = f.id;
            t.l1 = f.l1;
            t.l2 = f.l2;
            t.l3 = f.l3;
            t.l4 = f.l4;
            t.l5 = f.l5;
            t.s1 = f.s1;
            t.s2 = f.s2;
            t.s3 = f.s3;
            t.b1 = f.b1;
            t.b2 = f.b2;
            t.b3 = f.b3;
            return t;
        }

        @Override public int getLength() { return -1; }

        @Override
        public void serialize(Rec r, DataOutputView o) throws IOException {
            o.writeByte(r.kind);
            o.writeLong(r.id);
            if (r.kind == Q20Job.OTHER) return;
            o.writeLong(r.l1);
            o.writeLong(r.l2);
            o.writeLong(r.l3);
            if (r.kind == Q20Job.CAT10) {
                o.writeLong(r.l4);
                o.writeLong(r.l5);
            }
            if (r.b1 == null && r.b2 == null && r.b3 == null) {
                writeStr(o, r.s1);
                writeStr(o, r.s2);
                writeStr(o, r.s3);
            } else {
                writeBytes(o, r.b1);
                writeBytes(o, r.b2);
                writeBytes(o, r.b3);
            }
        }

        private static void writeStr(DataOutputView o, StringData s) throws IOException {
            if (s == null) {
                o.writeInt(-1);
                return;
            }
            writeBytes(o, s.toString().getBytes(StandardCharsets.UTF_8));
        }

        private static void writeBytes(DataOutputView o, byte[] b) throws IOException {
            if (b == null) {
                o.writeInt(-1);
                return;
            }
            o.writeInt(b.length);
            o.write(b);
        }

        private static byte[] readBytes(DataInputView in) throws IOException {
            int n = in.readInt();
            if (n < 0) return null;
            byte[] b = new byte[n];
            in.readFully(b);
            return b;
        }

        @Override
        public Rec deserialize(DataInputView in) throws IOException {
            return deserialize(new Rec(), in);
        }

        @Override
        public Rec deserialize(Rec r, DataInputView in) throws IOException {
            r.kind = in.readByte();
            r.id = in.readLong();
            r.s1 = r.s2 = r.s3 = null;
            if (r.kind == Q20Job.OTHER) {
                r.b1 = r.b2 = r.b3 = null;
                return r;
            }
            r.l1 = in.readLong();
            r.l2 = in.readLong();
            r.l3 = in.readLong();
            if (r.kind == Q20Job.CAT10) {
                r.l4 = in.readLong();
                r.l5 = in.readLong();
            }
            r.b1 = readBytes(in);
            r.b2 = readBytes(in);
            r.b3 = readBytes(in);
            return r;
        }

        @Override
        public void copy(DataInputView in, DataOutputView o) throws IOException {
            serialize(deserialize(in), o);
        }

        @Override
        public TypeSerializerSnapshot<Rec> snapshotConfiguration() {
            return new RecSnapshot();
        }
    }

    /** Snapshot of the stateless serializer. */
    public static final class RecSnapshot extends SimpleTypeSerializerSnapshot<Rec> {
        public RecSnapshot() {
            super(Ser::new);
        }
    }
}
