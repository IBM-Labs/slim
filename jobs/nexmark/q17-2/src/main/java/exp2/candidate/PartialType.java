// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.serialization.SerializerConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.TypeSerializerSingleton;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;

import java.io.IOException;

/** Type information with a hand-written serializer for {@link Q17Job.Partial} (shuffle only, never in state). */
public final class PartialType extends TypeInformation<Q17Job.Partial> {
    @Override public boolean isBasicType() { return false; }
    @Override public boolean isTupleType() { return false; }
    @Override public int getArity() { return 1; }
    @Override public int getTotalFields() { return 1; }
    @Override public Class<Q17Job.Partial> getTypeClass() { return Q17Job.Partial.class; }
    @Override public boolean isKeyType() { return false; }
    @Override public TypeSerializer<Q17Job.Partial> createSerializer(SerializerConfig config) { return Ser.INSTANCE; }
    @Override public String toString() { return "Partial"; }
    @Override public boolean equals(Object o) { return o instanceof PartialType; }
    @Override public int hashCode() { return 17; }
    @Override public boolean canEqual(Object o) { return o instanceof PartialType; }

    public static final class Ser extends TypeSerializerSingleton<Q17Job.Partial> {
        static final Ser INSTANCE = new Ser();

        @Override public boolean isImmutableType() { return false; }
        @Override public Q17Job.Partial createInstance() { return new Q17Job.Partial(); }

        @Override
        public Q17Job.Partial copy(Q17Job.Partial f) {
            return copy(f, new Q17Job.Partial());
        }

        @Override
        public Q17Job.Partial copy(Q17Job.Partial f, Q17Job.Partial t) {
            t.auction = f.auction; t.day = f.day; t.n = f.n; t.nNull = f.nNull; t.r1 = f.r1; t.r2 = f.r2;
            t.min = f.min; t.max = f.max; t.sum = f.sum;
            return t;
        }

        @Override public int getLength() { return -1; }

        @Override
        public void serialize(Q17Job.Partial p, DataOutputView o) throws IOException {
            o.writeLong(p.auction);
            o.writeInt(p.day);
            Q17Job.writeVar(o, p.n);
            Q17Job.writeVar(o, p.nNull);
            Q17Job.writeVar(o, p.r1);
            Q17Job.writeVar(o, p.r2);
            o.writeLong(p.min);
            o.writeLong(p.max);
            o.writeLong(p.sum);
        }

        @Override
        public Q17Job.Partial deserialize(DataInputView in) throws IOException {
            return deserialize(new Q17Job.Partial(), in);
        }

        @Override
        public Q17Job.Partial deserialize(Q17Job.Partial p, DataInputView in) throws IOException {
            p.auction = in.readLong();
            p.day = in.readInt();
            p.n = Q17Job.readVar(in);
            p.nNull = Q17Job.readVar(in);
            p.r1 = Q17Job.readVar(in);
            p.r2 = Q17Job.readVar(in);
            p.min = in.readLong();
            p.max = in.readLong();
            p.sum = in.readLong();
            return p;
        }

        @Override
        public void copy(DataInputView in, DataOutputView o) throws IOException {
            serialize(deserialize(in), o);
        }

        @Override
        public TypeSerializerSnapshot<Q17Job.Partial> snapshotConfiguration() {
            return new Snap();
        }
    }

    public static final class Snap extends SimpleTypeSerializerSnapshot<Q17Job.Partial> {
        public Snap() {
            super(() -> Ser.INSTANCE);
        }
    }
}
