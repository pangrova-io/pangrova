package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.EmbeddingModelRevision;
import org.pangrova.protocol.meta.v1.EmbeddingModelsPage;
import org.pangrova.protocol.meta.v1.ReadEmbeddingModelsRequest;
import org.pangrova.protocol.meta.v1.ReadEmbeddingModelsResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Exact, tenant-qualified model registry. Credentials are resolved only at the serving endpoint. */
@Internal
public final class EmbeddingAuthorityClient {
    private static final int MAX_FIELD = 1024;
    private static final int MAX_DIRECTORY = 64;
    private static final int MAX_FRAME = 512 * 1024;
    private static final int INCARNATION_BYTES = 16;
    private static final String INVALID = "Invalid embedding model selection";
    private static final byte[] DOMAIN = ascii("PANGROVA-EMBEDDING-V1\0");
    private static final MethodDescriptor<ReadEmbeddingModelsRequest, ReadEmbeddingModelsResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadEmbeddingModelsMethod(),
                    ReadEmbeddingModelsResponse.parser(), MAX_FRAME);

    private final Channel channel;
    private final ReadRoute route;
    private final ByteString certificate;

    EmbeddingAuthorityClient(Channel channel, MetaRoute route, ByteString certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = Objects.requireNonNull(certificate);
        SourceAuthorityChecks.requireNonzeroDigest(certificate.toByteArray(), "Coordinator certificate");
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Invalid model authority route");
        }
    }

    public enum Result { APPLIED, DENIED, CONFLICT, UNKNOWN }

    /** Current MODEL authorization is evaluated before a missing point lookup is disclosed. */
    public Optional<List<EmbeddingModelRevision>> read(String tenant, String principal, Optional<String> name,
            boolean manage, Instant deadline, MetaCallDeadline workflow) {
        return select(tenant, principal, name, manage, deadline, workflow).map(Selection::models);
    }

    /** A managed reference is positive evidence only. Other connectors may also own definitions. */
    public enum Dependency { ABSENT_MODEL, MANAGED_ICEBERG, UNPROVEN }

    public Optional<Dependency> managedReference(String tenant, String principal, String name,
            Instant deadline, MetaCallDeadline workflow) {
        return select(tenant, principal, Optional.of(name), true, deadline, workflow)
                .map(page -> page.managedIcebergReference().map(present ->
                        present ? Dependency.MANAGED_ICEBERG : Dependency.UNPROVEN).orElse(Dependency.ABSENT_MODEL));
    }

    private record Selection(List<EmbeddingModelRevision> models, Optional<Boolean> managedIcebergReference) {}

    private Optional<Selection> select(String tenant, String principal, Optional<String> name,
            boolean manage, Instant deadline, MetaCallDeadline workflow) {
        if (manage && name.isEmpty()) throw new IllegalArgumentException("Management requires an exact model");
        var builder = ReadEmbeddingModelsRequest.newBuilder().setRoute(route).setTenant(tenant)
                .setPrincipal(principal).setManage(manage).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        name.ifPresent(builder::setName);
        var request = builder.build();
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
            if (reason == Reason.PERMISSION_DENIED) return Optional.empty();
            throw new IllegalStateException("Model authority unavailable: " + reason);
        }
        if (!response.hasPage()) throw invalid(INVALID);
        return Optional.of(checked(request, response.getPage(), workflow));
    }

    private static Selection checked(ReadEmbeddingModelsRequest request, EmbeddingModelsPage page,
                                               MetaCallDeadline workflow) {
        if (!request.equals(page.getSelection()) || !page.hasApplied() || !page.hasObservedAt()
                || !page.hasObservationExpiresAt() || page.getModelsCount() > (request.hasName() ? 1 : MAX_DIRECTORY)) {
            throw invalid(INVALID);
        }
        var deadline = MetaWireCodec.decodeInstant(request.getAbsoluteDeadline());
        var observed = ReadObservationChecks.requireReadCut(request.getRoute(), page.getSelection().getRoute(),
                page.getApplied(), page.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(
                observed, page.getObservationExpiresAt(), deadline, INVALID));
        ByteString previous = ByteString.EMPTY;
        for (var model : page.getModelsList()) {
            if (!model.getTenant().equals(request.getTenant())
                    || request.hasName() && !request.getName().equals(model.getName())
                    || ByteString.unsignedLexicographicalComparator().compare(previous, model.getNameBytes()) >= 0) {
                throw invalid(INVALID);
            }
            canonical(model);
            previous = model.getNameBytes();
        }
        boolean hasReference = request.getManage() && request.hasName() && page.getModelsCount() == 1;
        if (page.hasManagedIcebergReference() != hasReference) throw invalid(INVALID);
        return new Selection(page.getModelsList(),
                hasReference ? Optional.of(page.getManagedIcebergReference()) : Optional.empty());
    }

    /** Exactly one command and, on ambiguous completion, resolution of that original command. */
    public Result publish(String principal, EmbeddingModelRevision model, Optional<EmbeddingModelRevision> previous,
            SourceCoordinatorActor actor, Instant deadline, MetaCallDeadline workflow) {
        if (!certificate.equals(ByteString.copyFrom(actor.certificateSha256()))) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        var row = canonical(model);
        var request = original(route, principal, row, previous, actor, deadline);
        return new SourceMutationCall<>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!receipt.hasEmbedding()
                    || !receipt.getEmbedding().getModelSha256().equals(ByteString.copyFrom(hash(DOMAIN, row)))) {
                throw invalid("Mismatched model revision");
            }
            return Result.APPLIED;
        }, EmbeddingAuthorityClient::refused, Result.UNKNOWN).mutate(deadline, workflow);
    }

    private static Result refused(Reason reason) {
        return switch (reason) {
            case PERMISSION_DENIED -> Result.DENIED;
            case CONFLICT -> Result.CONFLICT;
            default -> throw new IllegalStateException("Model publication refused: " + reason);
        };
    }

    private static SourceAuthorityMutationRequest original(ReadRoute route, String principal, byte[] row,
            Optional<EmbeddingModelRevision> previous, SourceCoordinatorActor actor, Instant deadline) {
        var attempt = UUID.randomUUID();
        var operation = ByteString.copyFrom(encode(out -> {
            out.writeLong(attempt.getMostSignificantBits());
            out.writeLong(attempt.getLeastSignificantBits());
        }));
        byte[] body = encode(out -> {
            actor.write(out);
            text(out, principal, MAX_FIELD);
            out.writeBoolean(previous.isPresent());
            if (previous.isPresent()) out.write(hash(DOMAIN, canonical(previous.orElseThrow())));
            out.write(row);
        });
        var encoded = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_EMBEDDING_VALUE, operation, body, deadline);
        return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                .setEmbedding(encoded.envelope()).build();
    }

    /** Covers every selected field including the immutable model identity and deployment. */
    public static ByteString digest(EmbeddingModelRevision model) {
        return ByteString.copyFrom(hash(DOMAIN, canonical(model)));
    }

    static byte[] canonical(EmbeddingModelRevision model) {
        if (model.getIncarnation().size() != INCARNATION_BYTES
                || model.getIncarnation().equals(ByteString.copyFrom(new byte[INCARNATION_BYTES]))
                || model.getVersion() < 0 || model.getDimension() <= 0 || model.getMaxBatch() <= 0
                || model.getMaxRps() <= 0 || model.getName().equals("*")
                || !model.getUnknownFields().asMap().isEmpty()) {
            throw invalid(INVALID);
        }
        var reference = model.getCredentialReference();
        if (!reference.isEmpty() && !reference.matches("[A-Za-z0-9-]+://[^?#@\\p{Cntrl}]+")) {
            throw invalid("Expected a provider-qualified credential reference");
        }
        SourceAuthorityChecks.requireNonzeroDigest(model.getDeploymentSignature().toByteArray(), "deployment");
        return encode(out -> {
            text(out, model.getTenant(), MAX_FIELD);
            text(out, model.getName(), MAX_FIELD);
            model.getIncarnation().writeTo(out);
            out.writeInt(model.getVersion());
            text(out, model.getProvider(), MAX_FIELD);
            text(out, model.getEndpoint(), MAX_FIELD);
            optional(out, reference);
            out.writeInt(model.getDimension());
            optional(out, model.getQueryPrefix());
            optional(out, model.getDocumentPrefix());
            out.writeInt(model.getMaxBatch());
            out.writeInt(model.getMaxRps());
            text(out, model.getDeploymentVersion(), MAX_FIELD);
            model.getDeploymentSignature().writeTo(out);
        });
    }

    private static void optional(DataOutputStream out, String value) throws IOException {
        var bytes = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(value));
        if (value.indexOf(0) >= 0 || bytes.remaining() > MAX_FIELD) throw invalid(INVALID);
        out.writeShort(bytes.remaining());
        while (bytes.hasRemaining()) out.writeByte(bytes.get());
    }
}
