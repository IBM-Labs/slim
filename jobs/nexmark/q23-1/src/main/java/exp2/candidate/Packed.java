// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;

import java.io.IOException;

/**
 * Compact byte encoding of the stored rows. A string is a varint header (0 = null, else 1 + 2 * length + mode) and
 * either 6-bit packed chars (mode 1: every char is a space or in '@'..'~', which holds for Nexmark's generated text)
 * or raw UTF-8 bytes (mode 0). Longs are zigzag varints.
 */
final class Packed {
    private Packed() {}

    static void writeVar(DataOutputSerializer o, long v) throws IOException {
        while ((v & ~0x7FL) != 0) {
            o.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        o.writeByte((int) v);
    }

    static long readVar(DataInputDeserializer in) throws IOException {
        long v = 0;
        int s = 0;
        while (true) {
            int b = in.readUnsignedByte();
            v |= (long) (b & 0x7F) << s;
            if ((b & 0x80) == 0) {
                return v;
            }
            s += 7;
        }
    }

    static void writeLong(DataOutputSerializer o, long v) throws IOException {
        writeVar(o, (v << 1) ^ (v >> 63));
    }

    static long readLong(DataInputDeserializer in) throws IOException {
        long z = readVar(in);
        return (z >>> 1) ^ -(z & 1);
    }

    private static int code6(int c) {
        if (c == ' ') {
            return 0;
        }
        return c >= '@' && c <= '~' ? c - '?' : -1;
    }

    static void writeString(DataOutputSerializer o, StringData sd) throws IOException {
        if (sd == null) {
            o.writeByte(0);
            return;
        }
        byte[] u = sd.toBytes();   // UTF-8; packable chars are ASCII, so bytes = chars
        boolean pack = true;
        for (byte b : u) {
            if (code6(b) < 0) {
                pack = false;
                break;
            }
        }
        writeVar(o, 1 + 2L * u.length + (pack ? 1 : 0));
        if (!pack) {
            o.write(u);
            return;
        }
        int acc = 0, bits = 0;
        for (byte b : u) {
            acc = (acc << 6) | code6(b);
            bits += 6;
            if (bits >= 8) {
                bits -= 8;
                o.writeByte((acc >>> bits) & 0xFF);
            }
        }
        if (bits > 0) {
            o.writeByte((acc << (8 - bits)) & 0xFF);
        }
    }

    static StringData readString(DataInputDeserializer in) throws IOException {
        long h = readVar(in);
        if (h == 0) {
            return null;
        }
        int len = (int) ((h - 1) >>> 1);
        byte[] u = new byte[len];
        if (((h - 1) & 1) == 0) {
            in.readFully(u);
            return BinaryStringData.fromBytes(u);
        }
        int acc = 0, bits = 0;
        for (int i = 0; i < len; i++) {
            if (bits < 6) {
                acc = (acc << 8) | in.readUnsignedByte();
                bits += 8;
            }
            bits -= 6;
            int c = (acc >>> bits) & 0x3F;
            u[i] = (byte) (c == 0 ? ' ' : c + '?');
        }
        return BinaryStringData.fromBytes(u);
    }

    /** Copies one encoded string from in to out unchanged. */
    static void copyString(DataInputDeserializer in, DataOutputSerializer out) throws IOException {
        long h = readVar(in);
        writeVar(out, h);
        if (h == 0) {
            return;
        }
        int len = (int) ((h - 1) >>> 1);
        int n = ((h - 1) & 1) == 0 ? len : (len * 6 + 7) / 8;
        for (int i = 0; i < n; i++) {
            out.writeByte(in.readUnsignedByte());
        }
    }
}
