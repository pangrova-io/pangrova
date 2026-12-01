package org.pangrova.connector.api.materialization;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/** Immutable, typed grouping-key membership of one connector-proven logical change interval. */
@Experimental
public record AffectedKeyMembership(List<Field> fields, List<Key> keys) {

    public static final String PROOF_VERSION = "affected-key-membership-v1";
    private static final int MAX_FIELDS = 16;
    private static final int MAX_KEYS = 16_384;
    private static final long MAX_CANONICAL_BYTES = 8L * 1024 * 1024;

    /** Canonical scalar text is deliberately not executable SQL. */
    public enum ScalarType {
        BOOLEAN, INTEGER, LONG, STRING, DATE;

        void requireCanonical(String text) {
            if (text == null) return;
            try {
                String canonical = switch (this) {
                    case BOOLEAN -> {
                        if (!text.equals("true") && !text.equals("false")) {
                            throw new IllegalArgumentException("Invalid boolean key");
                        }
                        yield text;
                    }
                    case INTEGER -> Integer.toString(Integer.parseInt(text));
                    case LONG -> Long.toString(Long.parseLong(text));
                    case STRING -> {
                        if (!StandardCharsets.UTF_8.newEncoder().canEncode(text) || text.indexOf(0) >= 0) {
                            throw new IllegalArgumentException("Invalid UTF-8 scalar key");
                        }
                        yield text;
                    }
                    case DATE -> LocalDate.parse(text).toString();
                };
                if (!canonical.equals(text)) throw new IllegalArgumentException("Non-canonical key value");
            } catch (RuntimeException invalid) {
                throw new IllegalArgumentException("Invalid canonical affected-key scalar", invalid);
            }
        }
    }

    /** Stable format field identity and source column. */
    public record Field(int id, String name, ScalarType type) {
        public Field {
            if (id <= 0 || name == null || name.isBlank() || name.indexOf(0) >= 0
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(name)) {
                throw new IllegalArgumentException("Affected-key field identity is incomplete");
            }
            Objects.requireNonNull(type, "type");
        }
    }

    /** SQL NULL is represented by absent canonical text, not the string "null". */
    public record Value(Field field, String canonical) {
        public Value {
            Objects.requireNonNull(field, "field");
            field.type().requireCanonical(canonical);
        }
    }

    /** One tuple of grouping values in field-ID order. */
    public record Key(List<Value> values) {
        public Key {
            values = List.copyOf(values);
        }
    }

    public AffectedKeyMembership {
        fields = List.copyOf(fields);
        keys = List.copyOf(keys);
        validateFields(fields);
        validateKeys(fields, keys);
    }

    private static void validateFields(List<Field> fields) {
        if (fields.isEmpty() || fields.size() > MAX_FIELDS) {
            throw new IllegalArgumentException("Affected-key membership requires a bounded field set");
        }
        int previous = 0;
        var names = new HashSet<String>();
        for (Field field : fields) {
            if (field.id() <= previous || !names.add(field.name().toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException("Affected-key fields must have unique increasing IDs and names");
            }
            previous = field.id();
        }
    }

    private static void validateKeys(List<Field> fields, List<Key> keys) {
        if (keys.size() > MAX_KEYS) {
            throw new IllegalArgumentException("Affected-key membership exceeds its tuple limit");
        }
        long bytes = 0;
        Key previous = null;
        for (Key key : keys) {
            if (!key.values().stream().map(Value::field).toList().equals(fields)
                    || (previous != null && compare(previous, key) >= 0)) {
                throw new IllegalArgumentException("Affected-key tuples must match the ordered fields and be unique");
            }
            for (Value value : key.values()) {
                if (value.canonical() != null) bytes += value.canonical().getBytes(StandardCharsets.UTF_8).length;
                if (bytes > MAX_CANONICAL_BYTES) {
                    throw new IllegalArgumentException("Affected-key membership exceeds its canonical byte limit");
                }
            }
            previous = key;
        }
    }

    /** Total canonical ordering independent of source-file traversal. */
    public static int compare(Key left, Key right) {
        if (left.values().size() != right.values().size()) {
            return Integer.compare(left.values().size(), right.values().size());
        }
        for (int index = 0; index < left.values().size(); index++) {
            int compared = Comparator.nullsFirst(Comparator.<String>naturalOrder())
                    .compare(left.values().get(index).canonical(), right.values().get(index).canonical());
            if (compared != 0) return compared;
        }
        return 0;
    }

    /** Binds membership to tenant, source, both exact endpoints and their shape/policy. */
    public String fingerprint(SourceRef source, String tenant, SourceSnapshotRef from, SourceSnapshotRef to) {
        MessageDigest digest = Sha256Digests.sha256();
        for (String frame : List.of(PROOF_VERSION, source.connectorId(), source.catalog(), source.schema(),
                source.table(), tenant, from.snapshotToken(), to.snapshotToken(),
                from.schemaFingerprint(), to.schemaFingerprint(), from.policyFingerprint(), to.policyFingerprint(),
                Integer.toString(fields.size()), Integer.toString(keys.size()))) {
            Sha256Digests.updateUtf8Frame(digest, frame);
        }
        for (Field field : fields) {
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(field.id()));
            Sha256Digests.updateUtf8Frame(digest, field.name());
            Sha256Digests.updateUtf8Frame(digest, field.type().name());
        }
        for (Key key : keys) {
            for (Value value : key.values()) {
                Sha256Digests.updateUtf8Frame(digest, value.canonical());
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Proof of complete re-evaluation must bind the exact membership plan. */
    public static String verificationFingerprint(String planFingerprint) {
        if (!Sha256Digests.isSha256Hex(planFingerprint)) {
            throw new IllegalArgumentException("Affected-key plan fingerprint is invalid");
        }
        MessageDigest digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, PROOF_VERSION + ":verified");
        Sha256Digests.updateUtf8Frame(digest, planFingerprint);
        return HexFormat.of().formatHex(digest.digest());
    }
}
