package org.pangrova.metastore.client;

import org.pangrova.metastore.api.MetaRoute;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;

/** Bounded binary fields and envelope encodings shared by bootstrap records and signed pages. */
final class SourceBootstrapWire {
    static final int ROW_CHECKSUM_BYTES = 32;
    private static final byte[] STORAGE_DOMAIN = ascii("PANGROVA-META-STORAGE-V1\0");
    private static final byte[] ROLE_ACCEPTANCE_DOMAIN = ascii("pangrova-independent-role-acceptance-v1");
    private static final int PROVIDER_S3 = 1;
    private static final int PROVIDER_OSS = 2;
    static final int MAX_NAME_BYTES = 1024;
    private static final int MAX_INITIAL_RECORDS = 4096;
    private static final long MAX_INITIAL_BYTES = 16L * 1024 * 1024;
    private static final long MAX_REFERENCE_RECORDS = 1_000_000L;
    private static final long MAX_REFERENCE_BYTES = 512L * 1024 * 1024;
    private static final int MAX_SOURCE_POLICY_RECORDS = 4096;
    private static final long MAX_SOURCE_POLICY_BYTES = 8L * 1024 * 1024;
    static final int MAX_BOOTSTRAP_ROWS = 128;
    static final int MAX_TEXT_ITEMS = 4096;
    private static final int MAX_PREFIX_BYTES = 800;
    private static final int MAX_FRAME_BYTES = 65535;
    static final String ZERO_DIGEST = "0".repeat(64);
    static final int ROW_ENVELOPE_BYTES = 56;
    private static final int U32_TOP_SHIFT = 24;
    private static final int U32_MID_SHIFT = 16;
    private static final int U32_LOW_SHIFT = 8;
    static final int U64_TOP_SHIFT = 56;
    static final int BYTE_MASK = 0xff;
    private static final long BYTE_MASK_LONG = 0xffL;

    private SourceBootstrapWire() {}

    static byte[] envelope(int kind, long revision, long features, byte[] payload) {
        var out = new ByteArrayOutputStream();
        writeU16(out, kind);
        writeU16(out, 0);
        writeU64(out, features);
        writeU64(out, revision);
        writeU32(out, payload.length);
        out.writeBytes(payload);
        byte[] body = out.toByteArray();
        var digest = sha256Digest();
        digest.update(STORAGE_DOMAIN);
        digest.update(body);
        out.writeBytes(digest.digest());
        return out.toByteArray();
    }

    static void appendRoute(ByteArrayOutputStream out, MetaRoute route) {
        frame(out, route.clusterIncarnation());
        frame(out, route.groupId());
        frame(out, route.scopeId());
        writeU64(out, route.ownerEpoch());
        writeU64(out, route.directoryRevision());
        writeU64(out, route.authorityEpoch());
    }

    static void appendInstant(ByteArrayOutputStream out, Instant instant) {
        writeU64(out, instant.getEpochSecond());
        writeU32(out, instant.getNano());
    }

    static void texts(ByteArrayOutputStream out, List<String> values) {
        if (values == null || values.size() > MAX_TEXT_ITEMS) {
            throw new IllegalArgumentException("Invalid text roster");
        }
        writeU16(out, values.size());
        byte[] previous = null;
        for (String value : values) {
            requireText(value, "tenant ACL name", MAX_NAME_BYTES);
            byte[] next = utf8(value);
            requireNameOrder(previous, next);
            frame(out, next);
            previous = next;
        }
    }

    static void requireNameOrder(byte[] previous, byte[] next) {
        if (previous != null && Arrays.compareUnsigned(previous, next) >= 0) {
            throw new IllegalArgumentException("Tenant ACL names must be strictly ordered by UTF-8 bytes");
        }
    }

    static void frame(ByteArrayOutputStream out, byte[] value) {
        if (value.length > MAX_FRAME_BYTES) {
            throw new IllegalArgumentException("Framed value too large");
        }
        writeU16(out, value.length);
        out.writeBytes(value);
    }

    static void writeU16(ByteArrayOutputStream out, long value) {
        out.write((int) (value >>> U32_LOW_SHIFT) & BYTE_MASK);
        out.write((int) value & BYTE_MASK);
    }

    static void writeU32(ByteArrayOutputStream out, long value) {
        out.write((int) (value >>> U32_TOP_SHIFT) & BYTE_MASK);
        out.write((int) (value >>> U32_MID_SHIFT) & BYTE_MASK);
        out.write((int) (value >>> U32_LOW_SHIFT) & BYTE_MASK);
        out.write((int) value & BYTE_MASK);
    }

    static void writeU64(ByteArrayOutputStream out, long value) {
        for (int shift = U64_TOP_SHIFT; shift >= 0; shift -= 8) {
            out.write((int) (value >>> shift) & BYTE_MASK);
        }
    }

    static byte[] u32(int value) {
        return new byte[] {(byte) (value >>> U32_TOP_SHIFT), (byte) (value >>> U32_MID_SHIFT),
                (byte) (value >>> U32_LOW_SHIFT), (byte) value};
    }

    static byte[] u64(long value) {
        byte[] out = new byte[8];
        for (int i = 0; i < 8; i++) {
            out[i] = (byte) (value >>> (U64_TOP_SHIFT - 8 * i));
        }
        return out;
    }

    static long readU32(byte[] value, int offset) {
        return ((long) (value[offset] & BYTE_MASK) << U32_TOP_SHIFT)
                | ((long) (value[offset + 1] & BYTE_MASK) << U32_MID_SHIFT)
                | ((long) (value[offset + 2] & BYTE_MASK) << U32_LOW_SHIFT)
                | (value[offset + 3] & BYTE_MASK);
    }

    static long readU64(byte[] value, int offset) {
        long out = 0;
        for (int i = 0; i < 8; i++) {
            out = (out << 8) | (value[offset + i] & BYTE_MASK_LONG);
        }
        return out;
    }

    static byte[] concat(byte[] a, byte[] b, int bLength) {
        byte[] out = new byte[a.length + bLength];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, bLength);
        return out;
    }

    static byte[] sha256(byte[] value) {
        return sha256Digest().digest(value);
    }

    static MessageDigest sha256Digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    static byte[] fill(int value) {
        byte[] out = new byte[32];
        Arrays.fill(out, (byte) value);
        return out;
    }

    static String hex(byte[] value) {
        return java.util.HexFormat.of().formatHex(value);
    }

    static void requireProvider(int provider) {
        if (provider != PROVIDER_S3 && provider != PROVIDER_OSS) {
            throw new IllegalArgumentException("Unsupported object provider");
        }
    }

    static void requireText(String value, String label, int maxBytes) {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0
                || value.getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            throw new IllegalArgumentException("Invalid " + label);
        }
    }

    static void requirePrefix(String value) {
        if (value == null || value.isEmpty() || value.length() > MAX_PREFIX_BYTES
                || !value.matches("[A-Za-z0-9/_.=-]+")
                || Arrays.stream(value.split("/", -1))
                        .anyMatch(part -> part.isEmpty() || part.equals(".") || part.equals(".."))) {
            throw new IllegalArgumentException("Invalid private object key prefix");
        }
    }

    static void requireChecksum(byte[] raw) {
        byte[] checksum = sha256(Arrays.copyOfRange(concat(STORAGE_DOMAIN, raw, raw.length - ROW_CHECKSUM_BYTES), 0,
                STORAGE_DOMAIN.length + raw.length - ROW_CHECKSUM_BYTES));
        if (!MessageDigest.isEqual(checksum, Arrays.copyOfRange(raw, raw.length - ROW_CHECKSUM_BYTES,
                raw.length))) {
            throw new IllegalArgumentException("Source bootstrap row checksum differs");
        }
    }

    static void requirePolicyBounds(long maximumRecords, long maximumBytes, long watchEvents,
            long catalogBaselineMaxRecords, long catalogBaselineMaxBytes) {
        if (maximumRecords == 0 || maximumRecords > MAX_SOURCE_POLICY_RECORDS || maximumBytes == 0
                || maximumBytes > MAX_SOURCE_POLICY_BYTES || watchEvents == 0
                || catalogBaselineMaxRecords == 0 || catalogBaselineMaxRecords > MAX_SOURCE_POLICY_RECORDS
                || catalogBaselineMaxBytes == 0 || catalogBaselineMaxBytes > MAX_SOURCE_POLICY_BYTES
                || catalogBaselineMaxRecords > maximumRecords
                || catalogBaselineMaxBytes > maximumBytes) {
            throw new IllegalArgumentException("Invalid source scope policy bounds");
        }
    }

    static void requireInitialBounds(long records, long bytes, long authorizationRevision, long maxKeyBytes,
            long maxValueBytes, long referenceRecords, long referenceBytes) {
        if (records <= 0 || records > MAX_INITIAL_RECORDS || bytes <= 0 || bytes > MAX_INITIAL_BYTES
                || authorizationRevision == 0 || maxKeyBytes == 0 || maxValueBytes == 0
                || maxKeyBytes > bytes || maxValueBytes > bytes
                || referenceRecords <= 0 || referenceRecords > MAX_REFERENCE_RECORDS
                || referenceBytes <= 0 || referenceBytes > MAX_REFERENCE_BYTES) {
            throw new IllegalArgumentException("Invalid initial source authority checkpoint");
        }
    }
}
