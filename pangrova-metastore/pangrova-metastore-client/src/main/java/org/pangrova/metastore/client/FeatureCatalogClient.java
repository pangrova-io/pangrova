package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadFeatureCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadFeatureCatalogResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataInputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Feature versions, publication CAS and atomic Generation exports. */
@Internal
public final class FeatureCatalogClient {
    private static final String INVALID = "Invalid Feature Catalog record";
    private static final int MAX_TEXT = 1024;
    private static final int MAX_DOCUMENT = 48 * 1024;
    private static final int MAX_ROW = 56 * 1024;
    private static final int MAX_FRAME = 72 * 1024;
    private static final byte[] DOMAIN = ascii("PANGROVA-META-FEATURE-CATALOG-V17\0");

    private final Channel channel;
    private final ReadRoute route;

    FeatureCatalogClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    public record Key(String tenant, String catalog, String schema, String name, long version,
                      Optional<String> exportGeneration) {
        public Key {
            if (version < 0 || version == 0 && exportGeneration.isPresent()) throw invalid(INVALID);
            for (String part : List.of(tenant, catalog, schema, name, exportGeneration.orElse("none"))) {
                if (part.isBlank() || part.equals("*") || part.codePoints().anyMatch(Character::isISOControl)) {
                    throw invalid(INVALID);
                }
            }
        }
    }

    public sealed interface Value permits Definition, Head, Export {}

    public record Definition(String source, ByteString document) implements Value {
        public Definition {
            document = MetaWireCodec.snapshot(document);
            var parts = source.split("\\.", -1);
            if (parts.length != 3 || document.isEmpty() || document.size() > MAX_DOCUMENT) throw invalid(INVALID);
            for (var part : parts) if (part.isBlank() || part.equals("*")) throw invalid(INVALID);
        }
    }

    public record Head(long activeVersion, long epoch) implements Value {
        public Head {
            if (activeVersion <= 0 || epoch <= 0) throw invalid(INVALID);
        }
    }

    public record Export(String job, String artifact, ByteString dependency, ByteString submission) implements Value {
        public Export {
            dependency = MetaWireCodec.snapshot(dependency);
            submission = MetaWireCodec.snapshot(submission);
            SourceAuthorityChecks.requireNonzeroDigest(submission.toByteArray(), "Export job");
            SourceAuthorityChecks.requireNonzeroDigest(dependency.toByteArray(), "Export dependency");
            if (job.isBlank() || artifact.isBlank()) throw invalid(INVALID);
        }
    }

    public record Row(Key key, String principal, Instant at, Value value) {
        public Row {
            if (at == null || value == null || principal.isBlank() || principal.equals("*")
                    || (value instanceof Head) != (key.version() == 0)
                    || (value instanceof Export) != key.exportGeneration().isPresent()) throw invalid(INVALID);
        }

        byte[] canonical() {
            return encode(out -> {
                out.writeByte(1);
                text(out, key.tenant(), MAX_TEXT);
                text(out, key.catalog(), MAX_TEXT);
                text(out, key.schema(), MAX_TEXT);
                text(out, key.name(), MAX_TEXT);
                out.writeLong(key.version());
                out.writeBoolean(key.exportGeneration().isPresent());
                if (key.exportGeneration().isPresent()) text(out, key.exportGeneration().orElseThrow(), MAX_TEXT);
                text(out, principal, MAX_TEXT);
                out.writeLong(at.getEpochSecond());
                out.writeInt(at.getNano());
                if (value instanceof Definition definition) {
                    text(out, definition.source(), MAX_TEXT);
                    frame(out, definition.document().toByteArray());
                } else if (value instanceof Head head) {
                    out.writeLong(head.activeVersion());
                    out.writeLong(head.epoch());
                } else if (value instanceof Export export) {
                    text(out, export.job(), MAX_TEXT);
                    text(out, export.artifact(), MAX_TEXT);
                    out.write(export.dependency().toByteArray());
                    out.write(export.submission().toByteArray());
                }
            });
        }
    }

    public record Observed(long revision, Row row) {}

    /** Only an authoritative conflict may be interpreted as a failed compare-and-set. */
    public static final class Conflict extends IllegalStateException {
        private static final long serialVersionUID = 1L;
        private Conflict() { super("Feature Catalog revision conflict"); }
    }

    private static ByteString bytes(DataInputStream in, int max) throws IOException {
        int length = in.readUnsignedShort();
        if (length > max) throw invalid(INVALID);
        var value = in.readNBytes(length);
        if (value.length != length) throw invalid(INVALID);
        return ByteString.copyFrom(value);
    }

    private static String string(DataInputStream in) throws IOException {
        var value = bytes(in, MAX_TEXT);
        if (!value.isValidUtf8()) throw invalid(INVALID);
        return value.toStringUtf8();
    }

    static Row decode(Key expected, ByteString value) {
        try (var in = new DataInputStream(value.newInput())) {
            if (value.size() > MAX_ROW || in.readUnsignedByte() != 1) throw invalid(INVALID);
            var id = new Key(string(in), string(in), string(in), string(in), in.readLong(),
                    in.readBoolean() ? Optional.of(string(in)) : Optional.empty());
            if (!expected.equals(id)) throw invalid(INVALID);
            var principal = string(in);
            var at = Instant.ofEpochSecond(in.readLong(), in.readInt());
            Value payload;
            if (id.version() == 0) {
                payload = new Head(in.readLong(), in.readLong());
            } else if (id.exportGeneration().isPresent()) {
                payload = new Export(string(in), string(in), ByteString.copyFrom(in.readNBytes(32)),
                        ByteString.copyFrom(in.readNBytes(32)));
            } else {
                payload = new Definition(string(in), bytes(in, MAX_DOCUMENT));
            }
            var row = new Row(id, principal, at, payload);
            if (in.read() != -1 || !value.equals(ByteString.copyFrom(row.canonical()))) throw invalid(INVALID);
            return row;
        } catch (IOException | java.time.DateTimeException malformed) {
            throw invalid(INVALID);
        }
    }

    /** A missing row is returned only from a successful and unexpired ReadIndex observation. */
    public Optional<Observed> find(Key key, Instant deadline, MetaCallDeadline workflow) {
        var selection = ReadFeatureCatalogRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setTenant(key.tenant())
                .setCatalog(key.catalog()).setSchema(key.schema()).setName(key.name())
                .setVersion(key.version());
        key.exportGeneration().ifPresent(selection::setExportGeneration);
        var request = selection.build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadFeatureCatalogMethod(),
                ReadFeatureCatalogResponse.parser(), MAX_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) throw new IllegalStateException("Feature Catalog unavailable "
                + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        var result = response.getObservation();
        if (!response.hasObservation() || !request.equals(result.getSelection())
                || result.getRevision() < 0 || result.getRevision() > result.getApplied().getIndex()) {
            throw invalid(INVALID);
        }
        var observed = ReadObservationChecks.requireReadCut(route, result.getSelection().getRoute(),
                result.getApplied(), result.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed, result.getObservationExpiresAt(), deadline, INVALID));
        var value = result.getCanonicalRow();
        if (result.getRevision() == 0) {
            if (!value.isEmpty() || !result.getRowSha256().isEmpty()) throw invalid(INVALID);
            return Optional.empty();
        }
        if (!result.getRowSha256().equals(ByteString.copyFrom(Sha256Digests.sha256().digest(value.toByteArray())))) {
            throw invalid(INVALID);
        }
        var row = decode(key, value);
        workflow.requireLive();
        return Optional.of(new Observed(result.getRevision(), row));
    }

    public void apply(SourceCoordinatorActor actor, Row next, Optional<GenerationClient.Submission> build,
                      Instant deadline, MetaCallDeadline workflow) {
        if ((next.value() instanceof Export) != build.isPresent()) throw invalid(INVALID);
        if (next.value() instanceof Export export) {
            var job = build.orElseThrow();
            if (!job.tenant().equals(next.key().tenant()) || !job.principal().equals(next.principal())
                    || !job.job().equals(export.job()) || !job.artifact().equals(export.artifact())
                    || !job.generation().equals(next.key().exportGeneration().orElseThrow())
                    || !job.artifactType().equals("TABULAR_EXPORT") || !job.executionKind().equals("EXPORT")
                    || !export.submission().equals(ByteString.copyFrom(Sha256Digests.sha256().digest(job.canonical())))
                    || !job.dependency().equalsIgnoreCase(java.util.HexFormat.of().formatHex(
                            export.dependency().toByteArray()))) throw invalid(INVALID);
        }
        var body = encode(out -> {
            actor.write(out);
            out.write(next.canonical());
            if (build.isPresent()) out.write(build.orElseThrow().canonical());
        });
        var operation = ByteString.copyFrom(hash(DOMAIN, body));
        var intent = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_FEATURE_CATALOG_VALUE,
                operation, body, deadline);
        var request = SourceAuthorityChecks.original(route, operation, intent.intentSha256(), deadline)
                .setFeatureCatalog(intent.envelope()).build();
        var mutation = new SourceMutationCall<Boolean>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!operation.equals(receipt.getFeatureCatalogSha256())) throw invalid(INVALID);
            return true;
        }, reason -> {
            if (reason == org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.CONFLICT) throw new Conflict();
            throw new IllegalStateException("Feature Catalog refused " + reason);
        }, false);
        if (!mutation.mutate(deadline, workflow)) {
            throw new IllegalStateException("Feature Catalog submission remains unresolved");
        }
    }
}
