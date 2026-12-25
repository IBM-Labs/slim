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

/** Compact wire format of {@link Ev} for the shuffle: id, time, a kind byte, the name if any. */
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
    @Override public int hashCode() { return 17; }
    @Override public boolean canEqual(Object o) { return o instanceof EvType; }

    public static final class Ser extends TypeSerializerSingleton<Ev> {
        @Override public boolean isImmutableType() { return false; }
        @Override public Ev createInstance() { return new Ev(); }

        @Override
        public Ev copy(Ev from) {
            Ev e = new Ev();
            return copy(from, e);
        }

        @Override
        public Ev copy(Ev from, Ev to) {
            to.id = from.id;
            to.ts = from.ts;
            to.person = from.person;
            to.name = from.name;
            return to;
        }

        @Override public int getLength() { return -1; }

        @Override
        public void serialize(Ev e, DataOutputView out) throws IOException {
            out.writeLong(e.id);
            out.writeLong(e.ts);
            if (!e.person) {
                out.writeByte(0);
            } else if (e.name == null) {
                out.writeByte(1);
            } else {
                out.writeByte(2);
                out.writeUTF(e.name);
            }
        }

        @Override
        public Ev deserialize(DataInputView in) throws IOException {
            return deserialize(new Ev(), in);
        }

        @Override
        public Ev deserialize(Ev e, DataInputView in) throws IOException {
            e.id = in.readLong();
            e.ts = in.readLong();
            byte k = in.readByte();
            e.person = k != 0;
            e.name = k == 2 ? in.readUTF() : null;
            return e;
        }

        @Override
        public void copy(DataInputView in, DataOutputView out) throws IOException {
            serialize(deserialize(in), out);
        }

        @Override
        public TypeSerializerSnapshot<Ev> snapshotConfiguration() {
            return new Snap();
        }
    }

    public static final class Snap extends SimpleTypeSerializerSnapshot<Ev> {
        public Snap() {
            super(Ser::new);
        }
    }
}
