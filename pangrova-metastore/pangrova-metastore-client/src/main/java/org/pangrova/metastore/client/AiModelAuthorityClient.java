package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AiModelRevision;
import org.pangrova.protocol.meta.v1.AiModelsPage;
import org.pangrova.protocol.meta.v1.ModelKind;
import org.pangrova.protocol.meta.v1.ReadAiModelsRequest;
import org.pangrova.protocol.meta.v1.ReadAiModelsResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/**
 * Exact, tenant-qualified native AI_COMPLETE/MULTIMODAL model registry. The
 * logical name namespace is shared with legacy embedding revisions; a row
 * carries its kind, immutable incarnation, configuration version, provider
 * model identity and exact Worker deployment fence.
 */
@Internal
public final class AiModelAuthorityClient {
    private static final int MAX_FIELD = 1024;
    private static final int MAX_DIRECTORY = 64;
    private static final int MAX_CAPABILITIES = 64;
    private static final int MAX_FRAME = 512 * 1024;
    private static final int INCARNATION_BYTES = 16;
    private static final long MAX_MEDIA_BYTES = 0xffff_ffffL;
    private static final String INVALID = "Invalid AI model selection";
    private static final byte[] DOMAIN = ascii("PANGROVA-AI-MODEL-V1\0");
    private static final MethodDescriptor<ReadAiModelsRequest, ReadAiModelsResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadAiModelsMethod(),
                    ReadAiModelsResponse.parser(), MAX_FRAME);

    private final Channel channel;
    private final ReadRoute route;
    private final ByteString certificate;

    AiModelAuthorityClient(Channel channel, MetaRoute route, ByteString certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = Objects.requireNonNull(certificate);
        SourceAuthorityChecks.requireNonzeroDigest(certificate.toByteArray(), "Coordinator certificate");
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Invalid model authority route");
        }
    }

    public enum Result { APPLIED, DENIED, CONFLICT, UNKNOWN }

    /**
     * Reads native AI model revisions. An absent kind lists every AI_COMPLETE
     * and MULTIMODAL revision visible to the caller; a present kind filters to
     * one exact kind. Embedding revisions are never returned.
     */
    public Optional<List<AiModelRevision>> read(String tenant, String principal, Optional<String> name,
            Optional<ModelKind> kind, boolean manage, Instant deadline, MetaCallDeadline workflow) {
        if (manage && name.isEmpty()) throw new IllegalArgumentException("Management requires an exact model");
        kind.ifPresent(AiModelAuthorityClient::requireAiKind);
        var builder = ReadAiModelsRequest.newBuilder().setRoute(route).setTenant(tenant)
                .setPrincipal(principal).setManage(manage).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        name.ifPresent(builder::setName);
        kind.ifPresent(builder::setKind);
        var request = builder.build();
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
            if (reason == Reason.PERMISSION_DENIED) return Optional.empty();
            throw new IllegalStateException("Model authority unavailable: " + reason);
        }
        if (!response.hasPage()) throw invalid(INVALID);
        return Optional.of(checked(request, response.getPage(), workflow).models());
    }

    private record Selection(List<AiModelRevision> models) {}

    private static Selection checked(ReadAiModelsRequest request, AiModelsPage page,
                                     MetaCallDeadline workflow) {
        if (!request.equals(page.getSelection()) || !page.hasApplied() || !page.hasObservedAt()
                || !page.hasObservationExpiresAt()
                || page.getModelsCount() > (request.hasName() ? 1 : MAX_DIRECTORY)) {
            throw invalid(INVALID);
        }
        var deadline = MetaWireCodec.decodeInstant(request.getAbsoluteDeadline());
        var observed = ReadObservationChecks.requireReadCut(request.getRoute(), page.getSelection().getRoute(),
                page.getApplied(), page.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(
                observed, page.getObservationExpiresAt(), deadline, INVALID));
        ByteString previous = ByteString.EMPTY;
        for (var model : page.getModelsList()) {
            requireAiKind(model.getKind());
            if (!model.getTenant().equals(request.getTenant())
                    || request.hasName() && !request.getName().equals(model.getName())
                    || request.hasKind() && request.getKind() != model.getKind()
                    || ByteString.unsignedLexicographicalComparator().compare(previous, model.getNameBytes()) >= 0) {
                throw invalid(INVALID);
            }
            canonical(model);
            previous = model.getNameBytes();
        }
        return new Selection(page.getModelsList());
    }

    /** Exactly one command and, on ambiguous completion, resolution of that original command. */
    public Result publish(String principal, AiModelRevision model, Optional<AiModelRevision> previous,
            SourceCoordinatorActor actor, Instant deadline, MetaCallDeadline workflow) {
        if (!certificate.equals(ByteString.copyFrom(actor.certificateSha256()))) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        var row = canonical(model);
        var request = original(route, principal, row, previous, actor, deadline);
        return new SourceMutationCall<>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!receipt.hasAiModel()
                    || !receipt.getAiModel().getModelSha256().equals(ByteString.copyFrom(hash(DOMAIN, row)))) {
                throw invalid("Mismatched model revision");
            }
            return Result.APPLIED;
        }, AiModelAuthorityClient::refused, Result.UNKNOWN).mutate(deadline, workflow);
    }

    private static Result refused(Reason reason) {
        return switch (reason) {
            case PERMISSION_DENIED -> Result.DENIED;
            case CONFLICT -> Result.CONFLICT;
            default -> throw new IllegalStateException("Model publication refused: " + reason);
        };
    }

    private static SourceAuthorityMutationRequest original(ReadRoute route, String principal, byte[] row,
            Optional<AiModelRevision> previous, SourceCoordinatorActor actor, Instant deadline) {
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
                SourceIntentKind.SOURCE_INTENT_KIND_AI_MODEL_VALUE, operation, body, deadline);
        return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                .setAiModel(encoded.envelope()).build();
    }

    /** Covers every selected field including kind, model identity and deployment. */
    public static ByteString digest(AiModelRevision model) {
        return ByteString.copyFrom(hash(DOMAIN, canonical(model)));
    }

    static byte[] canonical(AiModelRevision model) {
        requireAiKind(model.getKind());
        if (model.getIncarnation().size() != INCARNATION_BYTES
                || model.getIncarnation().equals(ByteString.copyFrom(new byte[INCARNATION_BYTES]))
                || model.getVersion() < 0
                || model.getMaxOutputTokens() <= 0 || model.getMaxBatch() <= 0 || model.getMaxRps() <= 0
                || model.getName().equals("*")
                || !model.getUnknownFields().asMap().isEmpty()) {
            throw invalid(INVALID);
        }
        requireTextValue(model.getTenant());
        requireTextValue(model.getName());
        requireTextValue(model.getProvider());
        requireTextValue(model.getModel());
        requireTextValue(model.getEndpoint());
        requireTextValue(model.getDeploymentVersion());
        if (!model.getCredentialReference().isEmpty()
                && !model.getCredentialReference().matches("[A-Za-z0-9-]+://[^?#@\\p{Cntrl}]+")) {
            throw invalid("Expected a provider-qualified credential reference");
        }
        if (!validEndpoint(model.getEndpoint(), model.getCredentialReference().isEmpty())) {
            throw invalid("Invalid AI model endpoint");
        }
        if (model.getMaxMediaBytes() < 0 || model.getMaxMediaBytes() > MAX_MEDIA_BYTES) {
            throw invalid(INVALID);
        }
        if (model.getKind() == ModelKind.MODEL_KIND_MULTIMODAL) {
            if (model.getMaxMediaBytes() == 0) throw invalid(INVALID);
        } else if (model.getMaxMediaBytes() != 0) {
            throw invalid(INVALID);
        }
        if (model.getCapabilitiesCount() == 0 || model.getCapabilitiesCount() > MAX_CAPABILITIES) {
            throw invalid(INVALID);
        }
        byte[] previousCapability = null;
        for (var capability : model.getCapabilitiesList()) {
            requireTextValue(capability);
            byte[] encoded = capability.getBytes(StandardCharsets.UTF_8);
            if (previousCapability != null && Arrays.compareUnsigned(previousCapability, encoded) >= 0) {
                throw invalid("Capabilities must be unique and canonically ordered");
            }
            previousCapability = encoded;
        }
        SourceAuthorityChecks.requireNonzeroDigest(model.getDeploymentSignature().toByteArray(), "deployment");
        return encode(out -> {
            text(out, model.getTenant(), MAX_FIELD);
            text(out, model.getName(), MAX_FIELD);
            out.writeByte(model.getKind().getNumber());
            model.getIncarnation().writeTo(out);
            out.writeInt(model.getVersion());
            text(out, model.getProvider(), MAX_FIELD);
            text(out, model.getModel(), MAX_FIELD);
            text(out, model.getEndpoint(), MAX_FIELD);
            optional(out, model.getCredentialReference());
            out.writeShort(model.getCapabilitiesCount());
            for (var capability : model.getCapabilitiesList()) {
                text(out, capability, MAX_FIELD);
            }
            out.writeInt(model.getMaxOutputTokens());
            out.writeLong(model.getMaxMediaBytes());
            out.writeInt(model.getMaxBatch());
            out.writeInt(model.getMaxRps());
            text(out, model.getDeploymentVersion(), MAX_FIELD);
            model.getDeploymentSignature().writeTo(out);
        });
    }

    private static ModelKind requireAiKind(ModelKind kind) {
        if (kind != ModelKind.MODEL_KIND_AI_COMPLETE && kind != ModelKind.MODEL_KIND_MULTIMODAL) {
            throw invalid(INVALID);
        }
        return kind;
    }

    private static void requireTextValue(String value) {
        if (value == null || value.isBlank()
                || value.getBytes(StandardCharsets.UTF_8).length > MAX_FIELD
                || value.chars().anyMatch(Character::isISOControl)) {
            throw invalid(INVALID);
        }
    }

    private static boolean validEndpoint(String value, boolean anonymous) {
        int split = value.indexOf("://");
        if (split <= 0) return false;
        var scheme = value.substring(0, split);
        if (scheme.isEmpty() || !scheme.chars().allMatch(c ->
                (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-')) {
            return false;
        }
        var rest = value.substring(split + 3);
        if (rest.isEmpty() || rest.chars().anyMatch(c ->
                c == '?' || c == '#' || c == '@' || c == '\\' || Character.isWhitespace(c))) {
            return false;
        }
        int slash = rest.indexOf('/');
        var authority = slash < 0 ? rest : rest.substring(0, slash);
        if (authority.isEmpty()) return false;
        if (scheme.equalsIgnoreCase("https")) return true;
        if (!anonymous || !scheme.equalsIgnoreCase("http")) return false;
        return isLoopbackAuthority(authority);
    }

    private static boolean isLoopbackAuthority(String authority) {
        String host = authority;
        String port = null;
        if (authority.startsWith("[")) {
            int end = authority.indexOf(']');
            if (end < 0) return false;
            host = authority.substring(0, end + 1);
            if (end + 1 < authority.length()) {
                if (authority.charAt(end + 1) != ':') return false;
                port = authority.substring(end + 2);
            }
        } else {
            int colon = authority.indexOf(':');
            if (colon >= 0) {
                host = authority.substring(0, colon);
                port = authority.substring(colon + 1);
            }
        }
        if (!host.equals("localhost") && !host.equals("127.0.0.1") && !host.equals("[::1]")) {
            return false;
        }
        if (port == null) return true;
        if (port.isEmpty() || port.length() > 5 || !port.chars().allMatch(c -> c >= '0' && c <= '9')) {
            return false;
        }
        return Integer.parseInt(port) <= 65535;
    }

    private static void optional(DataOutputStream out, String value) throws IOException {
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        if (value.indexOf(0) >= 0 || bytes.length > MAX_FIELD) throw invalid(INVALID);
        out.writeShort(bytes.length);
        out.write(bytes);
    }
}
