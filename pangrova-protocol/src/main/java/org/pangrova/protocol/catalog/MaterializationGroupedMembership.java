package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ChangeSetMode;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

/**
 * Exact connector-proven grouping membership of one keyed/CDC materialization
 * interval, carried with the Meta-owned commitment over its tuples.
 *
 * <p>This is the original V17 wire section, never a re-derived local opinion:
 * tag {@code 0x7A}, {@code u16} field count, {@code {u32 id, u8 scalar, u16
 * name}} per field, {@code u32} key count, {@code {u8 present, u16 canonical
 * UTF-8}} per key/field, and the 32-byte Meta-owned digest. Keyed kinds carry
 * it exactly once; append and partition replacement never carry it, so their
 * durable bytes stay unchanged.</p>
 */
public final class MaterializationGroupedMembership {
    /** Distinct section tag; no existing interval tag changes. */
    public static final int MARKER = 0x7A;
    private static final int MAX_FIELDS = 16;
    private static final int MAX_KEYS = 16_384;
    private static final int MAX_NAME = 128;
    private static final int MAX_VALUE = 4096;
    private static final long MAX_CANONICAL_BYTES = 8L * 1024 * 1024;
    private static final String DOMAIN = "PANGROVA-META-MATERIALIZATION-GROUPED-MEMBERSHIP-V17\0";
    private static final int DIGEST_BYTES = 32;

    /** Stable source field scalar of one directly exposed grouping key. */
    public enum Scalar {
        BOOLEAN(1), INTEGER(2), LONG(3), STRING(4), DATE(5);

        private final int tag;

        Scalar(int tag) {
            this.tag = tag;
        }

        int tag() {
            return tag;
        }

        boolean requireCanonical(String value) {
            return switch (this) {
                case BOOLEAN -> value.equals("true") || value.equals("false");
                case INTEGER -> canonicalInteger(value);
                case LONG -> canonicalLong(value);
                case STRING -> value.indexOf('\0') < 0 && utf8(value).length <= MAX_VALUE;
                case DATE -> canonicalDate(value);
            };
        }

        static Scalar ofTag(int tag) {
            for (Scalar scalar : values()) {
                if (scalar.tag == tag) return scalar;
            }
            throw new IllegalArgumentException("Unrecognized grouped membership scalar");
        }

        /** Connector identity is the same ordered scalar set; no widening or relabel. */
        public static Scalar of(org.pangrova.connector.api.enums.AffectedKeyScalarType type) {
            return switch (type) {
                case BOOLEAN -> BOOLEAN;
                case INTEGER -> INTEGER;
                case LONG -> LONG;
                case STRING -> STRING;
                case DATE -> DATE;
            };
        }
    }

    /** Stable source field identity of one grouping key. */
    public record Field(int id, String name, Scalar scalar) {
        public Field {
            if (id <= 0 || name == null || name.isEmpty() || name.length() > MAX_NAME
                    || name.indexOf('\0') >= 0 || scalar == null) {
                throw new IllegalArgumentException("Grouped membership field identity is incomplete");
            }
        }
    }

    private final List<Field> fields;
    private final List<List<String>> keys;
    private final byte[] sha256;

    private MaterializationGroupedMembership(List<Field> fields, List<List<String>> keys, byte[] sha256) {
        this.fields = List.copyOf(fields);
        var copy = new ArrayList<List<String>>(keys.size());
        for (List<String> key : keys) copy.add(Collections.unmodifiableList(new ArrayList<>(key)));
        this.keys = Collections.unmodifiableList(copy);
        this.sha256 = sha256.clone();
        requireShape();
    }

    /** Exact typed membership whose Meta-owned digest is computed for this interval. */
    public static MaterializationGroupedMembership create(ChangeSetMode mode, UUID baseGeneration, long beforeSnapshot,
            long targetSnapshot, String tenant, String catalog, String schema, String table, UUID tableUuid,
            List<Field> fields, List<List<String>> keys) {
        var exact = digest(mode, baseGeneration, beforeSnapshot, targetSnapshot, tenant, catalog, schema, table,
                tableUuid, fields, keys);
        return new MaterializationGroupedMembership(fields, keys, exact);
    }

    /** Connector-proven membership converted without changing field or tuple identity. */
    public static MaterializationGroupedMembership create(ChangeSetMode mode, UUID baseGeneration, long beforeSnapshot,
            long targetSnapshot, String tenant, String catalog, String schema, String table, UUID tableUuid,
            org.pangrova.connector.api.materialization.AffectedKeyMembership proven) {
        java.util.Objects.requireNonNull(proven, "proven");
        var fields = new ArrayList<Field>(proven.fields().size());
        for (var field : proven.fields()) {
            fields.add(new Field(field.id(), field.name(), Scalar.of(field.type())));
        }
        var keys = new ArrayList<List<String>>(proven.keys().size());
        for (var key : proven.keys()) {
            var values = new ArrayList<String>(key.values().size());
            for (var value : key.values()) values.add(value.canonical());
            keys.add(values);
        }
        return create(mode, baseGeneration, beforeSnapshot, targetSnapshot, tenant, catalog, schema, table, tableUuid,
                fields, keys);
    }

    public List<Field> fields() {
        return fields;
    }

    public List<List<String>> keys() {
        return keys;
    }

    public byte[] sha256() {
        return sha256.clone();
    }

    public String sha256Hex() {
        return java.util.HexFormat.of().formatHex(sha256);
    }

    /** Exact encoded size of this section, including its leading tag. */
    public int sectionLength() {
        int length = 1 + 2;
        for (Field field : fields) length += 4 + 1 + 2 + utf8(field.name()).length;
        length += 4;
        for (List<String> key : keys) {
            for (String value : key) length += value == null ? 1 : 1 + 2 + utf8(value).length;
        }
        return length + DIGEST_BYTES;
    }

    /** Grouping kinds are exactly the kinds that must carry this section. */
    public static boolean grouped(ChangeSetMode mode) {
        return mode == ChangeSetMode.AFFECTED_KEY || mode == ChangeSetMode.CDC;
    }

    /** Exact original section bytes, without the leading tag. */
    public void write(DataOutputStream out) throws IOException {
        requireShape();
        out.writeByte(MARKER);
        out.writeShort(fields.size());
        for (Field field : fields) {
            out.writeInt(field.id());
            out.writeByte(field.scalar().tag());
            writeFrame(out, utf8(field.name()), MAX_NAME);
        }
        out.writeInt(keys.size());
        for (List<String> key : keys) {
            for (String value : key) {
                if (value == null) {
                    out.writeByte(0);
                } else {
                    out.writeByte(1);
                    writeFrame(out, utf8(value), MAX_VALUE);
                }
            }
        }
        out.write(sha256);
    }

    /** Reads one exact section from an approval/task buffer and advances it. */
    public static MaterializationGroupedMembership read(ByteBuffer input) {
        return read(new BufferInput(input));
    }

    /** Reads one exact section from the private native evidence stream. */
    public static MaterializationGroupedMembership read(DataInputStream input) throws IOException {
        return read(new StreamInput(input));
    }

    /** The digest is Meta-owned; a coordinator may not relabel another proof as this one. */
    public void requireDigest(ChangeSetMode mode, UUID baseGeneration, long beforeSnapshot, long targetSnapshot,
            String tenant, String catalog, String schema, String table, UUID tableUuid) {
        var actual = digest(mode, baseGeneration, beforeSnapshot, targetSnapshot, tenant, catalog, schema, table,
                tableUuid, fields, keys);
        if (!MessageDigest.isEqual(actual, sha256)) {
            throw new IllegalArgumentException("Grouped membership does not belong to this interval");
        }
    }

    /** Meta-owned commitment over the exact tuples, kind, endpoints and source. */
    public static byte[] digest(ChangeSetMode mode, UUID baseGeneration, long beforeSnapshot, long targetSnapshot,
            String tenant, String catalog, String schema, String table, UUID tableUuid,
            List<Field> fields, List<List<String>> keys) {
        var value = new MaterializationGroupedMembership(fields, keys, filled());
        var sha = Sha256Digests.sha256();
        sha.update(DOMAIN.getBytes(StandardCharsets.US_ASCII));
        sha.update((byte) modeTag(mode));
        sha.update(uuid(baseGeneration));
        sha.update(ByteBuffer.allocate(8).putLong(beforeSnapshot).array());
        sha.update(ByteBuffer.allocate(8).putLong(targetSnapshot).array());
        for (String text : List.of(tenant, catalog, schema, table)) {
            var bytes = utf8(text);
            sha.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
            sha.update(bytes);
        }
        sha.update(uuid(tableUuid));
        sha.update(ByteBuffer.allocate(2).putShort((short) fields.size()).array());
        for (Field field : fields) {
            sha.update(ByteBuffer.allocate(4).putInt(field.id()).array());
            sha.update((byte) field.scalar().tag());
            var name = utf8(field.name());
            sha.update(ByteBuffer.allocate(4).putInt(name.length).array());
            sha.update(name);
        }
        sha.update(ByteBuffer.allocate(4).putInt(keys.size()).array());
        for (List<String> key : keys) {
            for (String text : key) {
                if (text == null) {
                    sha.update((byte) 0);
                } else {
                    var bytes = utf8(text);
                    sha.update((byte) 1);
                    sha.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
                    sha.update(bytes);
                }
            }
        }
        return sha.digest();
    }

    /** Shared original kind tag with Meta's IntervalKind and the Worker approval. */
    public static int modeTag(ChangeSetMode mode) {
        if (mode == null) throw new IllegalArgumentException("Missing materialization interval mode");
        return switch (mode) {
            case APPEND_ONLY -> 1;
            case PARTITION_REPLACE -> 2;
            case AFFECTED_KEY -> 3;
            case CDC -> 4;
        };
    }

    private void requireShape() {
        if (fields.isEmpty() || fields.size() > MAX_FIELDS || keys.size() > MAX_KEYS) {
            throw new IllegalArgumentException("Grouped membership exceeds its bounded shape");
        }
        int previous = 0;
        var names = new HashSet<String>();
        for (Field field : fields) {
            // Meta compares ASCII-lowercased names and bounds the UTF-8 bytes.
            if (field.id() <= previous || utf8(field.name()).length > MAX_NAME
                    || !names.add(asciiLower(field.name()))) {
                throw new IllegalArgumentException("Grouped membership fields must have unique increasing identity");
            }
            previous = field.id();
        }
        long bytes = 0;
        List<String> prior = null;
        for (List<String> key : keys) {
            if (key.size() != fields.size()) {
                throw new IllegalArgumentException("Grouped membership tuple width differs from its fields");
            }
            for (int index = 0; index < key.size(); index++) {
                String text = key.get(index);
                if (text == null) continue;
                int length = utf8(text).length;
                if (length > MAX_VALUE || !fields.get(index).scalar().requireCanonical(text)) {
                    throw new IllegalArgumentException("Grouped membership value is not canonical for its field");
                }
                bytes += length;
                if (bytes > MAX_CANONICAL_BYTES) {
                    throw new IllegalArgumentException("Grouped membership exceeds its canonical byte limit");
                }
            }
            if (prior != null && compare(prior, key) >= 0) {
                throw new IllegalArgumentException("Grouped membership tuples must be unique and ordered");
            }
            prior = key;
        }
        if (sha256.length != DIGEST_BYTES) throw new IllegalArgumentException("Grouped membership digest is invalid");
        boolean zero = true;
        for (byte value : sha256) {
            if (value != 0) {
                zero = false;
                break;
            }
        }
        if (zero) throw new IllegalArgumentException("Grouped membership digest is missing");
    }

    private static MaterializationGroupedMembership read(Input input) {
        try {
            if (input.u8() != MARKER) throw new IllegalArgumentException("Missing grouped membership section");
            int count = input.u16();
            if (count == 0 || count > MAX_FIELDS) {
                throw new IllegalArgumentException("Grouped membership field count is out of bounds");
            }
            var fields = new ArrayList<Field>(count);
            for (int index = 0; index < count; index++) {
                // Wire order is stable id, scalar tag, then framed canonical name.
                int id = input.u32();
                int scalar = input.u8();
                String name = text(input.bytes(input.u16()), MAX_NAME);
                fields.add(new Field(id, name, Scalar.ofTag(scalar)));
            }
            long keyCount = Integer.toUnsignedLong(input.u32());
            if (keyCount > MAX_KEYS) throw new IllegalArgumentException("Grouped membership key count is out of bounds");
            var keys = new ArrayList<List<String>>((int) keyCount);
            for (long key = 0; key < keyCount; key++) {
                var values = new ArrayList<String>(count);
                for (int index = 0; index < count; index++) {
                    int present = input.u8();
                    if (present == 0) {
                        values.add(null);
                    } else if (present == 1) {
                        values.add(text(input.bytes(input.u16()), MAX_VALUE));
                    } else {
                        throw new IllegalArgumentException("Grouped membership value presence is invalid");
                    }
                }
                keys.add(values);
            }
            return new MaterializationGroupedMembership(fields, keys, input.exact(DIGEST_BYTES));
        } catch (IOException failure) {
            throw new IllegalArgumentException("Grouped membership section is truncated", failure);
        }
    }

    private static int compare(List<String> left, List<String> right) {
        for (int index = 0; index < left.size(); index++) {
            String a = left.get(index);
            String b = right.get(index);
            if (a == null || b == null) {
                if (a == null && b == null) continue;
                return a == null ? -1 : 1;
            }
            int compared = Arrays.compareUnsigned(utf8(a), utf8(b));
            if (compared != 0) return compared;
        }
        return 0;
    }

    private static String text(byte[] bytes, int limit) {
        if (bytes.length > limit) {
            throw new IllegalArgumentException("Grouped membership text exceeds its bounds");
        }
        var value = new String(bytes, StandardCharsets.UTF_8);
        if (!Arrays.equals(bytes, utf8(value)) || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Grouped membership text is not canonical UTF-8");
        }
        return value;
    }

    private static void writeFrame(DataOutputStream out, byte[] value, int limit) throws IOException {
        if (value.length > limit) throw new IllegalArgumentException("Grouped membership text exceeds its bounds");
        out.writeShort(value.length);
        out.write(value);
    }

    private static boolean canonicalInteger(String value) {
        try {
            return Integer.toString(Integer.parseInt(value)).equals(value);
        } catch (NumberFormatException invalid) {
            return false;
        }
    }

    private static boolean canonicalLong(String value) {
        try {
            return Long.toString(Long.parseLong(value)).equals(value);
        } catch (NumberFormatException invalid) {
            return false;
        }
    }

    private static boolean canonicalDate(String value) {
        if (value.length() != 10 || value.charAt(4) != '-' || value.charAt(7) != '-') return false;
        for (int index = 0; index < 10; index++) {
            if (index == 4 || index == 7) continue;
            char digit = value.charAt(index);
            if (digit < '0' || digit > '9') return false;
        }
        int year = Integer.parseInt(value.substring(0, 4));
        int month = Integer.parseInt(value.substring(5, 7));
        int day = Integer.parseInt(value.substring(8, 10));
        boolean leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        int days = switch (month) {
            case 1, 3, 5, 7, 8, 10, 12 -> 31;
            case 4, 6, 9, 11 -> 30;
            case 2 -> leap ? 29 : 28;
            default -> 0;
        };
        return day >= 1 && day <= days;
    }

    private static byte[] uuid(UUID value) {
        if (value == null || value.equals(new UUID(0, 0))) {
            throw new IllegalArgumentException("Grouped membership requires an exact identity");
        }
        return ByteBuffer.allocate(16).putLong(value.getMostSignificantBits()).putLong(value.getLeastSignificantBits()).array();
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    /** Meta lowercases field names over ASCII only; no Unicode case folding. */
    private static String asciiLower(String value) {
        var chars = value.toCharArray();
        for (int index = 0; index < chars.length; index++) {
            if (chars[index] >= 'A' && chars[index] <= 'Z') chars[index] = (char) (chars[index] + 32);
        }
        return new String(chars);
    }

    private static byte[] filled() {
        var digest = new byte[DIGEST_BYTES];
        Arrays.fill(digest, (byte) 1);
        return digest;
    }

    @Override public boolean equals(Object other) {
        return other instanceof MaterializationGroupedMembership value && fields.equals(value.fields)
                && keys.equals(value.keys) && Arrays.equals(sha256, value.sha256);
    }

    @Override public int hashCode() {
        return 31 * (31 * fields.hashCode() + keys.hashCode()) + Arrays.hashCode(sha256);
    }

    @Override public String toString() {
        return "MaterializationGroupedMembership" + fields + "/" + keys.size() + "/" + sha256Hex();
    }

    private interface Input {
        int u8() throws IOException;

        int u16() throws IOException;

        int u32() throws IOException;

        byte[] bytes(int length) throws IOException;

        byte[] exact(int length) throws IOException;
    }

    private record BufferInput(ByteBuffer buffer) implements Input {
        @Override public int u8() { return Byte.toUnsignedInt(buffer.get()); }

        @Override public int u16() { return Short.toUnsignedInt(buffer.getShort()); }

        @Override public int u32() { return buffer.getInt(); }

        @Override public byte[] bytes(int length) {
            var value = new byte[length];
            buffer.get(value);
            return value;
        }

        @Override public byte[] exact(int length) {
            return bytes(length);
        }
    }

    private record StreamInput(DataInputStream input) implements Input {
        @Override public int u8() throws IOException { return input.readUnsignedByte(); }

        @Override public int u16() throws IOException { return input.readUnsignedShort(); }

        @Override public int u32() throws IOException { return input.readInt(); }

        @Override public byte[] bytes(int length) throws IOException {
            var value = input.readNBytes(length);
            if (value.length != length) throw new IOException("Truncated grouped membership section");
            return value;
        }

        @Override public byte[] exact(int length) throws IOException {
            return bytes(length);
        }
    }
}
