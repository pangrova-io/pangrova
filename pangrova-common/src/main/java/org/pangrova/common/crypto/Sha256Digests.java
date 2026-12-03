package org.pangrova.common.crypto;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * SHA-256 digest utilities for hashing strings and byte arrays.
 *
 * <p>Provides convenient methods for computing SHA-256 digests and encoding
 * them as lowercase hexadecimal strings. Also exposes a factory method for
 * obtaining a fresh {@link MessageDigest} instance for streaming use cases.</p>
 *
 * <p>This is a stateless utility class — all methods are static, and the class
 * cannot be instantiated or subclassed.</p>
 *
 * <p>Thread safety: all methods are safe for concurrent use. Each invocation
 * creates its own {@link MessageDigest} instance (MessageDigest is not thread-safe).</p>
 */
public final class Sha256Digests {

    private Sha256Digests() {}

    /**
     * Computes the SHA-256 digest of the given string using UTF-8 encoding
     * and returns the result as a lowercase hexadecimal string.
     *
     * @param input the string to hash; must not be null
     * @return 64-character lowercase hex-encoded SHA-256 digest
     * @throws NullPointerException if {@code input} is null
     */
    public static String sha256Hex(String input) {
        return sha256Hex(input.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Computes the SHA-256 digest of the given byte array and returns the
     * result as a lowercase hexadecimal string.
     *
     * @param data the bytes to hash; must not be null
     * @return 64-character lowercase hex-encoded SHA-256 digest
     * @throws NullPointerException if {@code data} is null
     */
    public static String sha256Hex(byte[] data) {
        return HexFormat.of().formatHex(sha256().digest(data));
    }

    /**
     * Requires exactly 64 ASCII hexadecimal characters, accepting either case.
     * Does not normalize the value or verify the content it identifies.
     */
    public static void requireSha256(String value, String name) {
        if (value == null || !value.matches("[0-9a-fA-F]{64}")) {
            throw new IllegalArgumentException(name + " must be a SHA-256 hex digest");
        }
    }

    /**
     * Verifies a public SHA-256 integrity digest using constant-time binary comparison.
     *
     * @param data bytes whose integrity is checked; must not be null
     * @param expectedHex exact 64-character lowercase hexadecimal digest; no whitespace or case normalization
     * @return false for an absent, malformed or different expected digest
     * @throws NullPointerException if {@code data} is null, even when {@code expectedHex} is invalid
     */
    public static boolean matchesSha256(byte[] data, String expectedHex) {
        Objects.requireNonNull(data, "data must not be null");
        if (!isSha256Hex(expectedHex)) {
            return false;
        }
        byte[] expected = HexFormat.of().parseHex(expectedHex);
        return MessageDigest.isEqual(sha256().digest(data), expected);
    }

    /** Compares two canonical lowercase SHA-256 identities without an early exit on a differing digest byte. */
    public static boolean equalSha256(String left, String right) {
        if (!isSha256Hex(left) || !isSha256Hex(right)) {
            return false;
        }
        return MessageDigest.isEqual(HexFormat.of().parseHex(left), HexFormat.of().parseHex(right));
    }

    /** Checks canonical, lowercase ASCII SHA-256 text. Null and malformed values return false. */
    public static boolean isSha256Hex(String value) {
        if (value == null || value.length() != 64) {
            return false;
        }
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            if ((character < '0' || character > '9') && (character < 'a' || character > 'f')) {
                return false;
            }
        }
        return true;
    }

    /** Adds a length-prefixed UTF-8 field to a digest; null is distinct from empty text. */
    public static void updateUtf8Frame(MessageDigest digest, String value) {
        byte[] bytes = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes == null ? -1 : bytes.length).array());
        if (bytes != null) {
            digest.update(bytes);
        }
    }

    /**
     * Returns a fresh {@link MessageDigest} instance configured for SHA-256.
     *
     * <p>Useful for streaming digest computation where data is fed incrementally
     * via {@link MessageDigest#update(byte[])}.</p>
     *
     * @return a new SHA-256 {@link MessageDigest} instance
     * @throws IllegalStateException if the JVM does not support SHA-256
     *         (should never happen — SHA-256 is mandatory per the Java spec)
     */
    public static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    /** Returns an independent keyed MAC for a single signing or verification operation. */
    public static Mac hmacSha256(byte[] key) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, mac.getAlgorithm()));
            return mac;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("HMAC-SHA256 is unavailable", e);
        } catch (InvalidKeyException e) {
            throw new IllegalArgumentException("Invalid HMAC-SHA256 key", e);
        }
    }
}
