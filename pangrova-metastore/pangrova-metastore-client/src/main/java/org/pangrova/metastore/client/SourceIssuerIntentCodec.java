package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.utf8;

/** Exact original authenticated SQL session, frozen query and subject canonical source frames.
 * Pure values and encoders do not grant access; only the selected original issuer channel admits them.
 */
@Internal
public final class SourceIssuerIntentCodec {
    private static final int SUBJECT_DISCRIMINATOR = 24;
    private static final int SESSION_DISCRIMINATOR = 25;
    private static final int FREEZE_DISCRIMINATOR = 26;
    private static final int MAX_ID_BYTES = 128;
    private static final int MAX_TEXT_BYTES = 2048;
    private static final long MAX_REVISION = 4096;
    private static final long MAX_LIFETIME_MS = 86_400_000;
    private static final byte[] SCOPE = ascii("system/security-source-publication/v1");
    private static final byte[] INTENT_DOMAIN = ascii("PANGROVA-META-ORIGINAL-SOURCE-PUBLICATION-V17\0");
    private static final byte[] SESSION_OP = ascii("PANGROVA-META-SQL-SESSION-OP-V17\0");
    private static final byte[] FREEZE_OP = ascii("PANGROVA-META-SQL-QUERY-FREEZE-V17\0");
    private static final byte[] SUBJECT_OP = ascii("PANGROVA-META-FOREGROUND-SUBJECT-ISSUE-V17\0");
    private static final byte[] PROPERTIES_DOMAIN = ascii("original-sql-session-properties-v17\0");
    private static final byte[] ADMISSION_DOMAIN = ascii("original-query-sql-admission-v17\0");
    private static final byte[] SUBJECT_DOMAIN = ascii("PANGROVA-META-ORIGINAL-FOREGROUND-SUBJECT-V17\0");

    private SourceIssuerIntentCodec() {}

    public record Owner(String tenant, String principal) {}

    public record Issuer(Owner owner, String certificateSha256, long enrollmentRevision) {
        public Issuer {
            Objects.requireNonNull(owner);
            digestBytes(certificateSha256);
            if (enrollmentRevision <= 0) throw invalid();
        }
    }

    public enum PropertyName {
        CATALOG(1), SCHEMA(2), TIMEZONE(3), LOCALE(4);

        private final int wireTag;

        PropertyName(int wireTag) { this.wireTag = wireTag; }
    }

    public record Property(PropertyName name, String value) {
        public Property {
            Objects.requireNonNull(name);
            if (value == null || value.isBlank() || value.length() > 256
                    || value.codePoints().anyMatch(Character::isISOControl)) throw invalid();
        }
    }

    public sealed interface SessionAction permits OpenSession, SetProperty, CloseSession {
        UUID session();
        int tag();
    }

    public record OpenSession(UUID session, String openKeySha256, List<Property> properties,
            long lifetimeMillis) implements SessionAction {
        public OpenSession {
            requireSession(session);
            properties = List.copyOf(properties);
            requireOpenRequest(openKeySha256, lifetimeMillis, properties);
        }

        @Override public int tag() { return 1; }
    }

    public record SetProperty(UUID session, long expectedRevision, String assignmentOperation,
            SourceCatalogIntentCodec.DdlOwner executionOwner, Property property) implements SessionAction {
        public SetProperty {
            requireSession(session);
            Objects.requireNonNull(executionOwner);
            Objects.requireNonNull(property);
            if (!executionOwner.anchor().executionId().equals(assignmentOperation)) throw invalid();
            if (expectedRevision < 0 || expectedRevision >= MAX_REVISION) throw invalid();
        }

        @Override public int tag() { return 2; }
    }

    public record CloseSession(UUID session) implements SessionAction {
        public CloseSession { requireSession(session); }

        @Override public int tag() { return 3; }
    }

    /** Original immutable request identity; effective properties are validated by the original Java SQL owner. */
    public record FreezeQuery(Issuer issuer, String query, UUID session, long revision,
            String rawRequestSha256, List<Property> effectiveProperties) {
        public FreezeQuery {
            Objects.requireNonNull(issuer);
            requireSession(session);
            requireRevision(revision);
            digestBytes(rawRequestSha256);
            effectiveProperties = List.copyOf(effectiveProperties);
        }
    }

    /** Exact committed times supplied by Meta, never inferred from the local request. */
    public record FrozenAdmission(FreezeQuery original, Instant admittedAt, Instant expiresAt,
            String admissionSha256) {
        public FrozenAdmission {
            Objects.requireNonNull(original);
            Objects.requireNonNull(admittedAt);
            Objects.requireNonNull(expiresAt);
            if (!admittedAt.isBefore(expiresAt)) throw invalid();
            byte[] expected = digestBytes(admissionSha256);
            if (!MessageDigest.isEqual(expected, HexFormat.of().parseHex(admissionCommitment(original,
                    admittedAt, expiresAt)))) {
                throw invalid();
            }
        }
    }

    public record EncodedIssuerIntent(int discriminator, ByteString operationId, ByteString canonicalOriginalBody,
            ByteString intentSha256, Instant originalDeadline) {}

    static void requireOpenRequest(String key, long lifetime, List<Property> properties) {
        digestBytes(key);
        if (lifetime < 1000 || lifetime > MAX_LIFETIME_MS) throw invalid();
        propertiesCommitment(properties);
    }

    static ByteString sessionId(UUID session) {
        return ByteString.copyFrom(encode(out -> writeUuid(out, session)));
    }

    static ByteString assignmentOperationId(String operation) {
        return ByteString.copyFrom(encode(out -> out.write(utf8(operation, MAX_ID_BYTES))));
    }

    static void requireOwner(Owner owner) {
        encode(out -> writeOwner(out, owner));
    }

    /** Same original keyed open/assignment/close identity; an Open retry may have another candidate UUID. */
    public static EncodedIssuerIntent session(Issuer actor, SessionAction action, Instant deadline) {
        byte[] body = encode(out -> {
            writeActor(out, actor);
            writeSession(out, action, false);
        });
        byte[] stable = encode(out -> {
            writeOwner(out, actor.owner());
            writeSession(out, action, true);
        });
        byte[] op = hash(SESSION_OP, encode(out -> {
            writeOwner(out, actor.owner());
            out.writeByte(action.tag());
            if (action instanceof OpenSession open) {
                out.write(digestBytes(open.openKeySha256()));
            } else {
                writeUuid(out, action.session());
                if (action instanceof SetProperty set) frame(out, utf8(set.assignmentOperation(), MAX_ID_BYTES));
            }
        }));
        return intent(SESSION_DISCRIMINATOR, op, body, stable, deadline);
    }

    /** Freeze one original already authenticated query and its exact immutable selected session revision. */
    public static EncodedIssuerIntent freeze(FreezeQuery query, Instant deadline) {
        byte[] body = encode(out -> {
            writeActor(out, query.issuer());
            frame(out, utf8(query.query(), MAX_ID_BYTES));
            writeUuid(out, query.session());
            out.writeLong(query.revision());
            out.write(digestBytes(query.rawRequestSha256()));
            writeProperties(out, query.effectiveProperties());
        });
        byte[] op = hash(FREEZE_OP, encode(out -> frame(out, utf8(query.query(), MAX_ID_BYTES))));
        return intent(FREEZE_DISCRIMINATOR, op, body, body, deadline);
    }

    /** Original exact committed admission identity and current trusted issuer; no reusable user credential. */
    public static EncodedIssuerIntent subject(Issuer issuer, FrozenAdmission admission, Instant authenticatedAt,
            Instant subjectExpiresAt, String statementSha256, Instant deadline) {
        byte[] body = subjectBody(issuer, admission, authenticatedAt, subjectExpiresAt, statementSha256);
        if (deadline.isAfter(subjectExpiresAt)) throw invalid();
        byte[] op = hash(SUBJECT_OP, encode(out -> frame(out, utf8(admission.original().query(), MAX_ID_BYTES))));
        return intent(SUBJECT_DISCRIMINATOR, op, body, body, deadline);
    }

    /** Canonical exact durable subject commitment required by original DDL and source writes. */
    public static String subjectCommitment(Issuer issuer, FrozenAdmission admission, Instant authenticatedAt,
            Instant subjectExpiresAt, String statementSha256) {
        byte[] body = subjectBody(issuer, admission, authenticatedAt, subjectExpiresAt, statementSha256);
        return hex(hash(SUBJECT_DOMAIN, encode(out -> {
            frame(out, SCOPE);
            out.write(body);
        })));
    }

    private static byte[] subjectBody(Issuer issuer, FrozenAdmission admission, Instant authenticatedAt,
            Instant subjectExpiresAt, String statementSha256) {
        var query = admission.original();
        if (!issuer.owner().equals(query.issuer().owner()) || authenticatedAt.isAfter(admission.admittedAt())
                || !admission.admittedAt().isBefore(subjectExpiresAt)
                || subjectExpiresAt.isAfter(admission.expiresAt())) {
            throw invalid();
        }
        return encode(out -> {
            writeActor(out, issuer);
            frame(out, utf8(query.query(), MAX_ID_BYTES));
            writeUuid(out, query.session());
            out.writeLong(query.revision());
            out.write(digestBytes(admission.admissionSha256()));
            writeInstant(out, authenticatedAt);
            writeInstant(out, admission.admittedAt());
            writeInstant(out, subjectExpiresAt);
            out.write(digestBytes(statementSha256));
        });
    }

    /** Verify real selected admission fields against the same original canonical query and properties. */
    public static String admissionCommitment(FreezeQuery query, Instant admittedAt, Instant expiresAt) {
        return admissionCommitment(query.issuer().owner(), query.query(), query.session(), query.revision(),
                query.rawRequestSha256(), query.effectiveProperties(), admittedAt, expiresAt);
    }

    /** The original durable semantic value is independent of the issuing TLS leaf. */
    public static String admissionCommitment(Owner owner, String query, UUID session, long revision,
            String rawRequestSha256, List<Property> effectiveProperties, Instant admittedAt, Instant expiresAt) {
        requireSession(session);
        if (revision < 0 || revision > MAX_REVISION || !admittedAt.isBefore(expiresAt)) throw invalid();
        String scoped = Sha256Digests.sha256Hex(("pangrova-sql-session-v1\0" + owner.tenant() + "\0"
                + session + "\0" + revision + "\0" + rawRequestSha256).getBytes(StandardCharsets.UTF_8));
        return hex(hash(ADMISSION_DOMAIN, encode(out -> {
            writeOwner(out, owner);
            frame(out, utf8(query, MAX_ID_BYTES));
            writeUuid(out, session);
            out.writeLong(revision);
            writeInstant(out, admittedAt);
            writeInstant(out, expiresAt);
            out.write(digestBytes(rawRequestSha256));
            out.write(digestBytes(scoped));
            out.write(digestBytes(propertiesCommitment(effectiveProperties)));
        })));
    }

    /** Exact original SQL session request fingerprint, not a new credential. */
    public static String scopedRequestCommitment(FreezeQuery query) {
        return Sha256Digests.sha256Hex(("pangrova-sql-session-v1\0" + query.issuer().owner().tenant() + "\0"
                + query.session() + "\0" + query.revision() + "\0" + query.rawRequestSha256())
                .getBytes(StandardCharsets.UTF_8));
    }

    /** Exact original four durable property values in their canonical wire order. */
    public static String propertiesCommitment(List<Property> properties) {
        return hex(hash(PROPERTIES_DOMAIN, encode(out -> writeProperties(out, properties))));
    }

    private static EncodedIssuerIntent intent(int tag, byte[] operation, byte[] body, byte[] stable, Instant deadline) {
        Objects.requireNonNull(deadline);
        byte[] digest = hash(INTENT_DOMAIN, encode(out -> {
            frame(out, SCOPE);
            frame(out, operation);
            writeInstant(out, deadline);
            out.writeByte(tag);
            out.write(stable);
        }));
        return new EncodedIssuerIntent(tag, ByteString.copyFrom(operation), ByteString.copyFrom(body),
                ByteString.copyFrom(digest), deadline);
    }

    /** Exact original parsed SET property/value after genuine selected frozen admission. */
    public static String assignmentStatementCommitment(String admissionSha256, Property property) {
        return hex(hash(ascii("PANGROVA-QUERY-JOURNAL-SET-STATEMENT-V17\0"), encode(out -> {
            out.write(digestBytes(admissionSha256));
            writeProperty(out, property);
        })));
    }

    private static void writeSession(DataOutputStream out, SessionAction action, boolean stable) throws IOException {
        out.writeByte(action.tag());
        if (action instanceof OpenSession open) {
            if (!stable) writeUuid(out, action.session());
            out.write(digestBytes(open.openKeySha256()));
            writeProperties(out, open.properties());
            out.writeLong(open.lifetimeMillis());
        } else if (action instanceof SetProperty set) {
            writeUuid(out, set.session());
            out.writeLong(set.expectedRevision());
            frame(out, utf8(set.assignmentOperation(), MAX_ID_BYTES));
            SourceCatalogIntentCodec.writeOwner(out, set.executionOwner());
            writeProperty(out, set.property());
        } else {
            writeUuid(out, action.session());
        }
    }

    private static void writeActor(DataOutputStream out, Issuer issuer) throws IOException {
        writeOwner(out, issuer.owner());
        out.write(digestBytes(issuer.certificateSha256()));
        out.writeLong(issuer.enrollmentRevision());
    }

    static void writeOwner(DataOutputStream out, Owner owner) throws IOException {
        identity(out, owner.tenant());
        identity(out, owner.principal());
    }

    private static void identity(DataOutputStream out, String value) throws IOException {
        if (value == null || value.length() > 512 || value.codePoints().anyMatch(Character::isISOControl)) {
            throw invalid();
        }
        text(out, value, MAX_TEXT_BYTES);
    }

    private static void writeProperties(DataOutputStream out, List<Property> properties) throws IOException {
        if (properties.size() > 4) throw invalid();
        out.writeByte(properties.size());
        int prior = 0;
        for (Property property : properties) {
            int rank = property.name().wireTag;
            if (rank <= prior) throw invalid();
            writeProperty(out, property);
            prior = rank;
        }
    }

    private static void writeProperty(DataOutputStream out, Property property) throws IOException {
        out.writeByte(property.name().wireTag);
        text(out, property.value(), MAX_TEXT_BYTES);
    }

    static void writeInstant(DataOutputStream out, Instant time) throws IOException {
        out.writeLong(time.getEpochSecond());
        out.writeInt(time.getNano());
    }

    static void writeUuid(DataOutputStream out, UUID uuid) throws IOException {
        requireSession(uuid);
        out.writeLong(uuid.getMostSignificantBits());
        out.writeLong(uuid.getLeastSignificantBits());
    }

    private static void requireRevision(long revision) {
        if (revision < 0 || revision > MAX_REVISION) throw invalid();
    }

    private static void requireSession(UUID session) {
        if (session == null || (session.getMostSignificantBits() == 0 && session.getLeastSignificantBits() == 0)) {
            throw invalid();
        }
    }

    private static String hex(byte[] value) { return HexFormat.of().formatHex(value); }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid original SQL issuer intent");
    }
}
