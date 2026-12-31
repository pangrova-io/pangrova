package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogRouting;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogState;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogStorageContract;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogType;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogUse;
import org.pangrova.metastore.client.CatalogCellVerifier.NativeFormatOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.IntentEnvelope;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.CharBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Exact original catalog DDL/action encoder for SourceAuthority command27.
 * The canonical original body contains no accepted transport actor, observed
 * server clock, archive proof, arbitrary provider URI or unversioned ACK.
 */
@Internal
public final class SourceCatalogIntentCodec {
    private static final int MAX_QUERY_OPERATION_BYTES = 128;
    private static final int MAX_FRAME_BYTES = 0xffff;
    private static final int MAX_OWNER_TEXT = 4096;
    private static final int MAX_CATALOG_TEXT = 2048;
    private static final int MAX_TENANTS = 4096;
    private static final long MAX_CONFIG_BYTES = 4 * 1024 * 1024L;
    private static final int MAX_SOURCE_BODY = 512 * 1024;
    private static final byte[] SCOPE = ascii("system/security-source-publication/v1");
    private static final byte[] STATEMENT_DOMAIN = ascii("PANGROVA-META-ORIGINAL-CATALOG-DDL-V17\0");
    private static final byte[] OPERATION_DOMAIN = ascii("PANGROVA-META-ORIGINAL-CATALOG-CONFIG-OP-V17\0");
    private static final byte[] DRAFT_DOMAIN = ascii("PANGROVA-META-ORIGINAL-CATALOG-DRAFT-V17\0");
    private static final byte[] START_DOMAIN = ascii("PANGROVA-META-ORIGINAL-CATALOG-CONFIG-START-V17\0");
    private static final byte[] INTENT_DOMAIN = ascii("PANGROVA-META-ORIGINAL-SOURCE-PUBLICATION-V17\0");

    private SourceCatalogIntentCodec() {}

    /** Same original typed compact projection used by the current catalog verifier. */
    public record CatalogProjection(String name, String provider, String incarnation, CatalogType type,
            CatalogState state, CatalogUse use, long revision, List<String> tenants,
            Optional<CatalogStorageContract> storage, Optional<NativeFormatOwner> nativeFormatOwner) {
        public CatalogProjection {
            Objects.requireNonNull(type);
            Objects.requireNonNull(state);
            Objects.requireNonNull(use);
            tenants = List.copyOf(tenants);
            storage = Objects.requireNonNull(storage);
            nativeFormatOwner = Objects.requireNonNull(nativeFormatOwner);
            boolean nativeFormat = "iceberg".equals(provider) || "paimon".equals(provider);
            if (nativeFormat != nativeFormatOwner.isPresent() || nativeFormat && type != CatalogType.CONNECTOR) {
                throw invalid();
            }
        }
    }

    /** Exact pre-provider original target, not an immutable version or receipt. */
    public record CatalogDraft(CatalogProjection projection, TransferTarget target, String configurationFingerprint) {
        public CatalogDraft {
            Objects.requireNonNull(projection);
            Objects.requireNonNull(target);
            digestBytes(configurationFingerprint);
        }
    }

    /** Actual original query anchor plus selected Coordinator certificate/revision. */
    public record DdlOwner(ExecutionAnchor anchor, String coordinatorCertificate, long enrollmentRevision) {
        public DdlOwner {
            Objects.requireNonNull(anchor);
            digestBytes(coordinatorCertificate);
            if (enrollmentRevision <= 0) throw invalid();
            AnchorIdentity.requireOrdinaryExecution(anchor.executionId());
        }
    }

    /** Frozen original query and DDL declaration before subject issuance or provider I/O. */
    public sealed interface CatalogIntent permits DraftIntent, DropIntent {
        String queryId();
        String tenant();
        String principal();
        DdlOwner owner();
        Optional<String> expectedPrevious();
    }

    public record DropIntent(String queryId, String tenant, String principal, DdlOwner owner,
            String previousDigest, String name, String incarnation, long revision) implements CatalogIntent {
        public DropIntent {
            digestBytes(previousDigest);
            if (!owner.anchor().executionId().equals(queryId) || revision <= 0) throw invalid();
        }

        @Override
        public Optional<String> expectedPrevious() {
            return Optional.of(previousDigest);
        }
    }

    public record DraftIntent(String queryId, String tenant, String principal, DdlOwner owner,
            Optional<String> expectedPrevious, CatalogDraft draft) implements CatalogIntent {
        public DraftIntent {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(expectedPrevious);
            Objects.requireNonNull(draft);
            if (!owner.anchor().executionId().equals(queryId)) throw invalid();
        }
    }

    public record ProviderActor(String certificate, long enrollmentRevision) {
        public ProviderActor {
            digestBytes(certificate);
            if (enrollmentRevision <= 0) throw invalid();
        }
    }

    public sealed interface CatalogAction permits Reserve, Start, Ack, Verify, Save {
        int tag();
    }

    public record Reserve() implements CatalogAction {
        @Override public int tag() { return 1; }
    }

    public record Start(ProviderActor actor) implements CatalogAction {
        @Override public int tag() { return 2; }
    }

    public record Ack(ProviderActor actor, String startSha256, TransferObject original) implements CatalogAction {
        @Override public int tag() { return 3; }
    }

    public record Verify(ProviderActor actor, String startSha256, TransferObject original,
            CatalogProjection observedProjection, String observedFingerprint) implements CatalogAction {
        @Override public int tag() { return 4; }
    }

    public record Save() implements CatalogAction {
        @Override public int tag() { return 5; }
    }

    public record EncodedCatalogIntent(ByteString operationId, ByteString canonicalOriginalBody,
            ByteString intentSha256, Instant originalDeadline) {
        public EncodedCatalogIntent {
            operationId = MetaWireCodec.snapshot(operationId);
            canonicalOriginalBody = MetaWireCodec.snapshot(canonicalOriginalBody);
            intentSha256 = MetaWireCodec.snapshot(intentSha256);
        }

        IntentEnvelope envelope() {
            return IntentEnvelopeCodec.source(SourceIntentKind.SOURCE_INTENT_KIND_CATALOG_VALUE, canonicalOriginalBody);
        }

        @Override public ByteString operationId() { return MetaWireCodec.snapshot(operationId); }
        @Override public ByteString canonicalOriginalBody() {
            return MetaWireCodec.snapshot(canonicalOriginalBody);
        }
        @Override public ByteString intentSha256() { return MetaWireCodec.snapshot(intentSha256); }
    }

    /** Exact original foreground statement commitment before subject issuance. */
    public static String statementSha256(CatalogIntent intent) {
        return HexFormat.of().formatHex(hash(STATEMENT_DOMAIN, encode(out -> writeStable(out, intent))));
    }

    /** Canonical digest of the draft data, matching the Rust CatalogDraft commitment. */
    static String originalDraftDigest(CatalogDraft draft) {
        return HexFormat.of().formatHex(hash(DRAFT_DOMAIN, encode(out -> writeDraft(out, draft))));
    }

    /** Original START identity, distinct from the durable transfer cell commitment. */
    public static String startSha256(DraftIntent intent, ProviderActor actor) {
        byte[] draft = hash(DRAFT_DOMAIN, encode(out -> writeDraft(out, intent.draft())));
        byte[] start = hash(START_DOMAIN, encode(out -> {
            out.write(draft);
            writeActor(out, actor);
            frame(out, operationId(intent, 2));
        }));
        return HexFormat.of().formatHex(start);
    }

    private static byte[] operationId(CatalogIntent original, int action) {
        return hash(OPERATION_DOMAIN, encode(out -> {
            frame(out, utf8(original.queryId(), MAX_QUERY_OPERATION_BYTES));
            out.writeByte(action);
        }));
    }

    /** Exact canonical typed action body and stable operation digest, never a grant. */
    public static EncodedCatalogIntent encodeIntent(DraftIntent original, String subjectAttestation,
            CatalogAction action, Instant absoluteDeadline) {
        Objects.requireNonNull(action);
        Objects.requireNonNull(absoluteDeadline);
        byte[] body = encode(out -> {
            writeStable(out, original);
            writeOwner(out, original.owner());
            out.write(digestBytes(subjectAttestation));
            out.writeByte(action.tag());
            if (action instanceof Start a) {
                writeActor(out, a.actor());
            } else if (action instanceof Ack a) {
                writeActor(out, a.actor());
                writeOriginal(out, original.draft().target(), a.startSha256(), a.original());
            } else if (action instanceof Verify a) {
                writeActor(out, a.actor());
                writeOriginal(out, original.draft().target(), a.startSha256(), a.original());
                writeProjection(out, a.observedProjection());
                out.write(digestBytes(a.observedFingerprint()));
            }
        });
        return envelope(original, action.tag(), body, absoluteDeadline);
    }

    public static EncodedCatalogIntent encodeDrop(DropIntent original, String subjectAttestation,
            Instant absoluteDeadline) {
        byte[] body = encode(out -> {
            writeStable(out, original);
            writeOwner(out, original.owner());
            out.write(digestBytes(subjectAttestation));
            out.writeByte(6);
        });
        return envelope(original, 6, body, absoluteDeadline);
    }

    private static EncodedCatalogIntent envelope(CatalogIntent original, int tag, byte[] body, Instant absoluteDeadline) {
        byte[] operation = operationId(original, tag);
        byte[] intent = hash(INTENT_DOMAIN, encode(out -> {
            frame(out, SCOPE);
            frame(out, operation);
            out.writeLong(absoluteDeadline.getEpochSecond());
            out.writeInt(absoluteDeadline.getNano());
            out.writeByte(SourceIntentKind.SOURCE_INTENT_KIND_CATALOG_VALUE);
            out.write(body);
        }));
        return new EncodedCatalogIntent(ByteString.copyFrom(operation), ByteString.copyFrom(body),
                ByteString.copyFrom(intent), absoluteDeadline);
    }

    private static void writeStable(DataOutputStream out, CatalogIntent original) throws IOException {
        frame(out, utf8(original.queryId(), MAX_QUERY_OPERATION_BYTES));
        text(out, original.tenant(), MAX_CATALOG_TEXT);
        text(out, original.principal(), MAX_CATALOG_TEXT);
        out.writeByte(original.expectedPrevious().isPresent() ? 1 : 0);
        if (original.expectedPrevious().isPresent()) out.write(digestBytes(original.expectedPrevious().orElseThrow()));
        if (original instanceof DropIntent drop) {
            out.writeByte(2);
            text(out, drop.name(), MAX_CATALOG_TEXT);
            text(out, drop.incarnation(), MAX_CATALOG_TEXT);
            out.writeLong(drop.revision());
        } else {
            out.writeByte(1);
            writeDraft(out, ((DraftIntent) original).draft());
        }
    }

    private static void writeDraft(DataOutputStream out, CatalogDraft draft) throws IOException {
        writeProjection(out, draft.projection());
        out.write(draft.target().canonicalBytes(MAX_CONFIG_BYTES));
        out.write(digestBytes(draft.configurationFingerprint()));
    }

    static void writeProjection(DataOutputStream out, CatalogProjection value) throws IOException {
        text(out, value.name(), MAX_CATALOG_TEXT);
        text(out, value.provider(), MAX_CATALOG_TEXT);
        text(out, value.incarnation(), MAX_CATALOG_TEXT);
        if (value.revision() <= 0 || value.tenants().size() > MAX_TENANTS
                || value.use() == CatalogUse.PRIVATE_RETAINED_METADATA
                    && (value.type() != CatalogType.CONNECTOR || !value.provider().equals("paimon"))) {
            throw invalid();
        }
        int type = switch (value.type()) {
            case INTERNAL -> 1;
            case CONNECTOR -> 2;
            case FEDERATION -> 3;
        };
        out.writeByte(type);
        int state = switch (value.state()) {
            case CREATING -> 1;
            case ACTIVE -> 2;
            case DEGRADED -> 3;
            case SUSPENDED -> 4;
            case DROPPING -> 5;
        };
        out.writeByte(state);
        int use = switch (value.use()) {
            case SERVING -> 1;
            case PRIVATE_RETAINED_METADATA -> 2;
        };
        out.writeByte(use);
        out.writeLong(value.revision());
        out.writeShort(value.tenants().size());
        byte[] previous = null;
        for (String tenant : value.tenants()) {
            byte[] bytes = utf8(tenant, MAX_CATALOG_TEXT);
            if (previous != null && Arrays.compareUnsigned(previous, bytes) >= 0) throw invalid();
            frame(out, bytes);
            previous = bytes;
        }
        out.writeByte(value.storage().isPresent() ? 1 : 0);
        if (value.storage().isPresent()) {
            var storage = value.storage().orElseThrow();
            if (value.type() != CatalogType.CONNECTOR || !storage.provider().equals(value.provider())
                    || storage.revision() <= 0) throw invalid();
            text(out, storage.provider(), MAX_CATALOG_TEXT);
            out.writeInt(storage.revision());
            out.writeByte(routing(storage.s3()));
            out.writeByte(routing(storage.oss()));
            out.writeByte(routing(storage.other()));
        }
        // The provider selects this suffix. Other formats have no presence byte.
        if (value.nativeFormatOwner().isPresent()) {
            var owner = value.nativeFormatOwner().orElseThrow();
            out.writeByte(owner.internalMetaManaged() ? 1 : 2);
            if (owner.internalMetaManaged()) frame(out, owner.namespaceId().toByteArray());
        }
    }

    private static int routing(CatalogRouting routing) {
        return switch (routing) {
            case OUTSIDE_STANDARD_ROUTING -> 1;
            case VALIDATE_ONLY -> 2;
            case REQUIRE_STANDARD_BINDING -> 3;
        };
    }

    static void writeOwner(DataOutputStream out, DdlOwner owner) throws IOException {
        var anchor = owner.anchor();
        writeOwner(out, anchor.executionId(), anchor.ownerId(), anchor.ownerIncarnation(),
                anchor.fencingToken(), owner.coordinatorCertificate(), owner.enrollmentRevision());
    }

    static void writeOwner(DataOutputStream out, String queryId, String coordinatorId, String incarnation,
            long token, String certificate, long enrollmentRevision) throws IOException {
        text(out, queryId, MAX_OWNER_TEXT);
        text(out, coordinatorId, MAX_OWNER_TEXT);
        text(out, incarnation, MAX_OWNER_TEXT);
        out.writeLong(token);
        out.write(digestBytes(certificate));
        out.writeLong(enrollmentRevision);
    }

    private static void writeActor(DataOutputStream out, ProviderActor actor) throws IOException {
        out.write(digestBytes(actor.certificate()));
        out.writeLong(actor.enrollmentRevision());
    }

    private static void writeOriginal(DataOutputStream out, TransferTarget target, String startSha,
            TransferObject original) throws IOException {
        target.requireMatches(original, MAX_CONFIG_BYTES);
        out.write(digestBytes(startSha));
        original.encodeTo(out);
    }

    static byte[] utf8(String value, int max) throws IOException {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0) throw invalid();
        var encoded = StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT).encode(CharBuffer.wrap(value));
        if (encoded.remaining() > max) throw invalid();
        byte[] bytes = new byte[encoded.remaining()];
        encoded.get(bytes);
        return bytes;
    }

    static void text(DataOutputStream out, String value, int max) throws IOException {
        frame(out, utf8(value, max));
    }

    static void frame(DataOutputStream out, byte[] bytes) throws IOException {
        if (bytes.length == 0 || bytes.length > MAX_FRAME_BYTES) throw invalid();
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    static byte[] digestBytes(String value) {
        if (!Sha256Digests.isSha256Hex(value) || value.matches("0{64}")) throw invalid();
        return HexFormat.of().parseHex(value);
    }

    static byte[] ascii(String value) { return value.getBytes(StandardCharsets.US_ASCII); }

    static byte[] hash(byte[] domain, byte[] body) {
        var digest = Sha256Digests.sha256();
        digest.update(domain);
        return digest.digest(body);
    }

    static byte[] encode(Writer writer) {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            writer.write(out);
            if (bytes.size() > MAX_SOURCE_BODY) throw invalid();
            return bytes.toByteArray();
        } catch (IOException invalid) {
            throw invalid();
        }
    }

    @FunctionalInterface
    interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid canonical original catalog DDL intent");
    }
}
