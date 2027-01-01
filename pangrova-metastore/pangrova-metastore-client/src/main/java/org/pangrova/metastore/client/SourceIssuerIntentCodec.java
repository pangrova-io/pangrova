package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.IntentEnvelope;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.pangrova.metastore.client.codec.MetaWireCodec;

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
    private static final long LAST_UTC_SECOND = 253_402_300_799L;
    private static final long UUID_VERSION_MASK = 0xf000L;
    private static final long UUID_VERSION_8 = 0x8000L;
    private static final long UUID_VARIANT_PAYLOAD = 0x3fff_ffff_ffff_ffffL;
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

    /** The origin describes one authenticated request. It does not grant authority to issue it. */
    public sealed interface QueryOrigin permits Session, Ordinary, ScheduledQuality, ScheduledRun, ScheduledCdc, ScheduledMaterialization {}

    public record Session(UUID session, long revision) implements QueryOrigin {
        public Session {
            requireSession(session);
            requireRevision(revision);
        }
    }

    /** An authenticated foreground query without a selected SQL session. */
    public record Ordinary() implements QueryOrigin {}

    /** An internal quality read under one exact maintenance holder registration and epoch. */
    public record ScheduledQuality(long epoch, long holderGeneration, long holderToken) implements QueryOrigin {
        public ScheduledQuality {
            if (epoch <= 0 || holderGeneration <= 0 || holderToken <= 0) throw invalid();
        }
    }

    /** One UTC occurrence under an exact maintenance registration, rule revision and ACL cut. */
    public record ScheduledRun(ScheduledQuality term, long ruleId, long ruleRevision,
            long authorizationRevision, Instant scheduledAt) implements QueryOrigin {
        public ScheduledRun {
            Objects.requireNonNull(term);
            if (ruleId <= 0 || ruleRevision < ruleId || authorizationRevision <= 0) throw invalid();
            requireOccurrence(scheduledAt);
        }
    }

    /** The next physical offset defines a single window, even after lease takeover. */
    public record ScheduledCdc(long term, long generation, long token, long authorizationRevision, UUID checkpoint,
                               long streamEpoch, String definition, String topicDigest, int partition, long start,
                               long end) implements QueryOrigin {
        public ScheduledCdc {
            if (term <= 0 || generation <= 0 || token <= 0 || authorizationRevision <= 0
                    || checkpoint.equals(new UUID(0, 0)) || streamEpoch < 0 || partition < 0
                    || start < 0 || start >= end) throw invalid();
            digestBytes(definition);
            digestBytes(topicDigest);
        }

        public String key(String tenant) {
            return Sha256Digests.sha256Hex("pangrova-cdc-window-v1\0" + tenant + "\0" + checkpoint + "\0"
                    + streamEpoch + "\0" + topicDigest + "\0" + partition + "\0" + start);
        }

        public String queryId(String tenant) {
            return scheduledId(key(tenant));
        }
    }

    /** One exact materialization window; the current maintenance holder is not its identity. */
    public record ScheduledMaterialization(ScheduledQuality term, UUID incarnation, Instant occurrence,
            String occurrenceSha256, long definitionRevision, long objectEpoch, UUID generation,
            long scheduleVersion, long authorizationRevision) implements QueryOrigin {
        public ScheduledMaterialization {
            Objects.requireNonNull(term);
            requireSession(incarnation);
            requireSession(generation);
            Objects.requireNonNull(occurrence);
            digestBytes(occurrenceSha256);
            if (occurrenceSha256.equals("0".repeat(64))) throw invalid();
            if (occurrence.getEpochSecond() <= 0 || occurrence.getEpochSecond() > LAST_UTC_SECOND
                    || occurrence.getNano() % 1_000 != 0 || definitionRevision <= 0 || objectEpoch <= 0
                    || scheduleVersion <= 0 || authorizationRevision <= 0) throw invalid();
        }

        public String key() { return occurrenceSha256; }

        public String queryId() { return scheduledId(key()); }
    }

    /** Mirrors the actual tenant schedule row's exact immutable occurrence. */
    public static String materializationOccurrenceKey(String tenant, String catalog, String schema, String table,
            UUID incarnation, Instant due) {
        Objects.requireNonNull(due);
        if (due.getEpochSecond() <= 0 || due.getEpochSecond() > LAST_UTC_SECOND || due.getNano() % 1_000 != 0) {
            throw invalid();
        }
        return hex(hash("PANGROVA-META-MATERIALIZATION-OCCURRENCE-V17\0".getBytes(StandardCharsets.UTF_8),
                encode(out -> {
                    for (String part : List.of(tenant, catalog, schema, table)) {
                        if (part.equals("*")) throw invalid();
                        frame(out, utf8(part, 1024));
                    }
                    writeUuid(out, incarnation);
                    writeInstant(out, due);
                })));
    }

    private static void requireOccurrence(Instant at) {
        if (at == null || at.getNano() != 0 || at.getEpochSecond() <= 0 || at.getEpochSecond() > LAST_UTC_SECOND) {
            throw invalid();
        }
    }

    /** The timer identity survives loss of the original process and any change of term. */
    public static String scheduledRunKey(String tenant, long ruleId, Instant scheduledAt) {
        requireOccurrence(scheduledAt);
        QualityRuleIntentCodec.identifier(tenant, 256);
        if (ruleId <= 0) throw invalid();
        return Sha256Digests.sha256Hex("pangrova-quality-run-v1\0" + tenant + "\0" + ruleId + "\0"
                + scheduledAt.getEpochSecond());
    }

    /** UUIDv8 projected from the same occurrence digest as the immutable journal key. */
    public static String scheduledRunId(String tenant, long ruleId, Instant scheduledAt) {
        return scheduledId(scheduledRunKey(tenant, ruleId, scheduledAt));
    }

    private static String scheduledId(String key) {
        var bytes = java.nio.ByteBuffer.wrap(digestBytes(key));
        long high = bytes.getLong() & ~UUID_VERSION_MASK | UUID_VERSION_8;
        long low = bytes.getLong() & UUID_VARIANT_PAYLOAD | Long.MIN_VALUE;
        return new UUID(high, low).toString();
    }

    public record FreezeQuery(Issuer issuer, String query, QueryOrigin origin,
            String rawRequestSha256, List<Property> effectiveProperties) {
        public FreezeQuery {
            Objects.requireNonNull(issuer);
            digestBytes(rawRequestSha256);
            effectiveProperties = List.copyOf(effectiveProperties);
            requireProperties(origin, effectiveProperties);
            if (origin instanceof ScheduledMaterialization run && !run.queryId().equals(query)) {
                throw invalid();
            }
            if (origin instanceof ScheduledCdc run && !run.queryId(issuer.owner().tenant()).equals(query)) {
                throw invalid();
            }
            if (origin instanceof ScheduledRun run
                    && !scheduledRunId(issuer.owner().tenant(), run.ruleId(), run.scheduledAt()).equals(query)) {
                throw invalid();
            }
        }
    }

    private static void requireProperties(QueryOrigin origin, List<Property> properties) {
        if (!(Objects.requireNonNull(origin) instanceof Session) && !properties.isEmpty()) throw invalid();
    }

    private static void writeOrigin(DataOutputStream out, QueryOrigin origin) throws IOException {
        if (origin instanceof Session selected) {
            out.writeByte(1);
            writeUuid(out, selected.session());
            out.writeLong(selected.revision());
        } else if (origin instanceof Ordinary) {
            out.writeByte(2);
        } else if (origin instanceof ScheduledMaterialization run) {
            out.writeByte(6);
            out.writeLong(run.term().epoch());
            out.writeLong(run.term().holderGeneration());
            out.writeLong(run.term().holderToken());
            writeUuid(out, run.incarnation());
            writeInstant(out, run.occurrence());
            out.write(digestBytes(run.occurrenceSha256()));
            out.writeLong(run.definitionRevision());
            out.writeLong(run.objectEpoch());
            writeUuid(out, run.generation());
            out.writeLong(run.scheduleVersion());
            out.writeLong(run.authorizationRevision());
        } else if (origin instanceof ScheduledCdc run) {
            out.writeByte(5);
            out.writeLong(run.term());
            out.writeLong(run.generation());
            out.writeLong(run.token());
            out.writeLong(run.authorizationRevision());
            writeUuid(out, run.checkpoint());
            out.writeLong(run.streamEpoch());
            out.write(digestBytes(run.definition()));
            out.write(digestBytes(run.topicDigest()));
            out.writeInt(run.partition());
            out.writeLong(run.start());
            out.writeLong(run.end());
        } else if (origin instanceof ScheduledRun run) {
            out.writeByte(4);
            out.writeLong(run.term().epoch());
            out.writeLong(run.term().holderGeneration());
            out.writeLong(run.term().holderToken());
            out.writeLong(run.ruleId());
            out.writeLong(run.ruleRevision());
            out.writeLong(run.authorizationRevision());
            out.writeLong(run.scheduledAt().getEpochSecond());
        } else if (origin instanceof ScheduledQuality read) {
            out.writeByte(3);
            out.writeLong(read.epoch());
            out.writeLong(read.holderGeneration());
            out.writeLong(read.holderToken());
        } else {
            throw invalid();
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
            ByteString intentSha256, Instant originalDeadline) {
        public EncodedIssuerIntent {
            operationId = MetaWireCodec.snapshot(operationId);
            canonicalOriginalBody = MetaWireCodec.snapshot(canonicalOriginalBody);
            intentSha256 = MetaWireCodec.snapshot(intentSha256);
        }

        IntentEnvelope envelope() {
            return IntentEnvelopeCodec.source(discriminator, canonicalOriginalBody);
        }

        @Override public ByteString operationId() { return MetaWireCodec.snapshot(operationId); }
        @Override public ByteString canonicalOriginalBody() { return MetaWireCodec.snapshot(canonicalOriginalBody); }
        @Override public ByteString intentSha256() { return MetaWireCodec.snapshot(intentSha256); }
    }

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
        return intent(SourceIntentKind.SOURCE_INTENT_KIND_SESSION_VALUE, op, body, stable, deadline);
    }

    /** Freeze one authenticated foreground query with its original origin and properties. */
    public static EncodedIssuerIntent freeze(FreezeQuery query, Instant deadline) {
        byte[] body = encode(out -> {
            writeActor(out, query.issuer());
            frame(out, utf8(query.query(), MAX_ID_BYTES));
            writeOrigin(out, query.origin());
            out.write(digestBytes(query.rawRequestSha256()));
            writeProperties(out, query.effectiveProperties());
        });
        byte[] op = hash(FREEZE_OP, encode(out -> frame(out, utf8(query.query(), MAX_ID_BYTES))));
        return intent(SourceIntentKind.SOURCE_INTENT_KIND_FREEZE_QUERY_VALUE, op, body, body, deadline);
    }

    /** Original exact committed admission identity and current trusted issuer; no reusable user credential. */
    public static EncodedIssuerIntent subject(Issuer issuer, FrozenAdmission admission, Instant authenticatedAt,
            Instant subjectExpiresAt, String statementSha256, Instant deadline) {
        return subject(issuer, admission, authenticatedAt, subjectExpiresAt, statementSha256, deadline, null);
    }

    static EncodedIssuerIntent retainedFileSubject(Issuer issuer, FrozenAdmission admission, Instant authenticatedAt,
            Instant subjectExpiresAt, SourceTaskIntentCodec.Plan plan, Instant deadline) {
        return subject(issuer, admission, authenticatedAt, subjectExpiresAt, plan.commitment(), deadline, plan);
    }

    private static EncodedIssuerIntent subject(Issuer issuer, FrozenAdmission admission, Instant authenticatedAt,
            Instant subjectExpiresAt, String statementSha256, Instant deadline, SourceTaskIntentCodec.Plan file) {
        byte[] body = subjectBody(issuer, admission, authenticatedAt, subjectExpiresAt, statementSha256, file);
        if (deadline.isAfter(subjectExpiresAt)) throw invalid();
        byte[] op = hash(SUBJECT_OP, encode(out -> frame(out, utf8(admission.original().query(), MAX_ID_BYTES))));
        return intent(SourceIntentKind.SOURCE_INTENT_KIND_SUBJECT_VALUE, op, body, body, deadline);
    }

    /** Canonical exact durable subject commitment required by original DDL and source writes. */
    public static String subjectCommitment(Issuer issuer, FrozenAdmission admission, Instant authenticatedAt,
            Instant subjectExpiresAt, String statementSha256) {
        return subjectCommitment(subjectBody(issuer, admission, authenticatedAt, subjectExpiresAt, statementSha256, null));
    }

    static String subjectCommitment(byte[] body) {
        return hex(hash(SUBJECT_DOMAIN, encode(out -> {
            frame(out, SCOPE);
            out.write(body);
        })));
    }

    private static byte[] subjectBody(Issuer issuer, FrozenAdmission admission, Instant authenticatedAt,
            Instant subjectExpiresAt, String statementSha256, SourceTaskIntentCodec.Plan file) {
        var query = admission.original();
        if (!issuer.owner().equals(query.issuer().owner())
                || authenticatedAt.isAfter(admission.admittedAt())
                || !admission.admittedAt().isBefore(subjectExpiresAt)
                || subjectExpiresAt.isAfter(admission.expiresAt())) {
            throw invalid();
        }
        if (file != null) {
            var owner = file.owner();
            if (!(query.origin() instanceof Ordinary) || !query.issuer().equals(issuer)
                    || owner.retainedFileSha256().isEmpty() || !owner.admissionSha256().equals(admission.admissionSha256())
                    || !owner.coordinator().anchor().executionId().equals(query.query())
                    || owner.coordinator().coordinatorCertificate().equals(issuer.certificateSha256())
                    || !owner.source().tenant().equals(issuer.owner().tenant())
                    || !owner.principal().equals(issuer.owner().principal())) throw invalid();
        } else if (!(query.origin() instanceof Session)) {
            throw invalid();
        }
        return encode(out -> {
            writeActor(out, issuer);
            frame(out, utf8(query.query(), MAX_ID_BYTES));
            if (file == null) {
                var selected = (Session) query.origin();
                writeUuid(out, selected.session());
                out.writeLong(selected.revision());
            } else {
                out.write(new byte[16]); // Reserved discriminator, never a session UUID.
                SourceTaskIntentCodec.writePlan(out, file);
            }
            out.write(digestBytes(admission.admissionSha256()));
            writeInstant(out, authenticatedAt);
            writeInstant(out, admission.admittedAt());
            writeInstant(out, subjectExpiresAt);
            out.write(digestBytes(statementSha256));
        });
    }

    /** Verify real selected admission fields against the same original canonical query and properties. */
    public static String admissionCommitment(FreezeQuery query, Instant admittedAt, Instant expiresAt) {
        return admissionCommitment(query.issuer().owner(), query.query(), query.origin(),
                query.rawRequestSha256(), query.effectiveProperties(), admittedAt, expiresAt);
    }

    /** The original durable semantic value is independent of the issuing TLS leaf. */
    public static String admissionCommitment(Owner owner, String query, QueryOrigin origin,
            String rawRequestSha256, List<Property> effectiveProperties, Instant admittedAt, Instant expiresAt) {
        requireProperties(origin, effectiveProperties);
        if (!admittedAt.isBefore(expiresAt)) throw invalid();
        if (origin instanceof ScheduledMaterialization run
                && (!run.queryId().equals(query) || run.occurrence().isAfter(admittedAt))) throw invalid();
        if (origin instanceof ScheduledCdc run && !run.queryId(owner.tenant()).equals(query)) throw invalid();
        if (origin instanceof ScheduledRun run && (run.scheduledAt().isAfter(admittedAt)
                || !scheduledRunId(owner.tenant(), run.ruleId(), run.scheduledAt()).equals(query))) {
            throw invalid();
        }
        String scoped = scopedRequestCommitment(owner, origin, rawRequestSha256);
        return hex(hash(ADMISSION_DOMAIN, encode(out -> {
            writeOwner(out, owner);
            frame(out, utf8(query, MAX_ID_BYTES));
            writeOrigin(out, origin);
            writeInstant(out, admittedAt);
            writeInstant(out, expiresAt);
            out.write(digestBytes(rawRequestSha256));
            out.write(digestBytes(scoped));
            out.write(digestBytes(propertiesCommitment(effectiveProperties)));
        })));
    }

    public static String scopedRequestCommitment(FreezeQuery query) {
        return scopedRequestCommitment(query.issuer().owner(), query.origin(), query.rawRequestSha256());
    }

    /** Compute the exact original request scope before the issuer performs a retained acceptance read. */
    public static String scopedRequestCommitment(Owner owner, QueryOrigin origin, String rawRequestSha256) {
        requireOwner(owner);
        digestBytes(rawRequestSha256);
        String prefix;
        if (origin instanceof Session selected) {
            prefix = "pangrova-sql-session-v1\0" + owner.tenant() + "\0"
                    + selected.session() + "\0" + selected.revision() + "\0";
        } else if (origin instanceof ScheduledMaterialization run) {
            var term = run.term();
            prefix = "pangrova-materialization-scheduled-v1\0" + owner.tenant() + "\0" + owner.principal()
                    + "\0" + term.epoch() + "\0" + term.holderGeneration() + "\0" + term.holderToken()
                    + "\0" + run.incarnation() + "\0" + run.occurrence().getEpochSecond() + "\0"
                    + run.occurrence().getNano() + "\0" + run.occurrenceSha256() + "\0"
                    + run.definitionRevision() + "\0" + run.objectEpoch() + "\0" + run.generation()
                    + "\0" + run.scheduleVersion() + "\0" + run.authorizationRevision() + "\0";
        } else if (origin instanceof ScheduledCdc run) {
            prefix = "pangrova-cdc-execution-v1\0" + owner.tenant() + "\0" + owner.principal() + "\0"
                    + run.key(owner.tenant()) + "\0" + run.term() + "\0" + run.generation() + "\0"
                    + run.token() + "\0" + run.authorizationRevision() + "\0" + run.definition() + "\0"
                    + run.end() + "\0";
        } else if (origin instanceof ScheduledRun run) {
            var term = run.term();
            prefix = "pangrova-scheduled-run-v1\0" + owner.tenant() + "\0" + owner.principal() + "\0"
                    + term.epoch() + "\0" + term.holderGeneration() + "\0" + term.holderToken() + "\0"
                    + run.ruleId() + "\0" + run.ruleRevision() + "\0" + run.authorizationRevision() + "\0"
                    + run.scheduledAt().getEpochSecond() + "\0";
        } else if (origin instanceof ScheduledQuality read) {
            prefix = "pangrova-scheduled-quality-v1\0" + owner.tenant() + "\0" + owner.principal() + "\0"
                    + read.epoch() + "\0" + read.holderGeneration() + "\0" + read.holderToken() + "\0";
        } else if (origin instanceof Ordinary) {
            prefix = "pangrova-ordinary-query-v1\0" + owner.tenant() + "\0";
        } else {
            throw invalid();
        }
        return Sha256Digests.sha256Hex((prefix + rawRequestSha256).getBytes(StandardCharsets.UTF_8));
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
