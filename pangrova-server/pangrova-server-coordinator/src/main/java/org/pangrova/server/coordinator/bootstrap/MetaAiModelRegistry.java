package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException;
import org.pangrova.ai.control.exception.ModelAlreadyExistsException;
import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.ai.control.exception.VersionConflictException;
import org.pangrova.ai.control.model.AiModelAlterTarget;
import org.pangrova.ai.control.model.AiModelRegistry;
import org.pangrova.ai.control.model.AiModelRevision;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.meta.v1.ModelKind;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.secret.SecretReference;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/** Tenant-qualified native AI_COMPLETE/MULTIMODAL registry backed by Meta authority. */
final class MetaAiModelRegistry implements AiModelRegistry {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;

    MetaAiModelRegistry(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "AI models require MetaServer");
    }

    private record Selection(String principal, String tenant, Instant deadline,
                             MetaCallDeadline workflow, Runnable requireCurrent) {}

    private Selection select(UserIdentity user) {
        Objects.requireNonNull(user, "Authenticated model principal required");
        Instant deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var membership = new MetaTenantMembership(runtime.sourceCatalogAuthority(), runtime::requireConfirmedReady)
                .resolve(user.principal(), user.attributes().get("tenant_id"),
                        OptionalLong.empty(), deadline, workflow);
        return new Selection(user.principal(), membership.active().tenant(), deadline,
                workflow, membership.requireCurrent());
    }

    private List<AiModelAlterTarget> read(Selection selected, Optional<String> name,
                                          Optional<ModelKind> kind, boolean manage, String operation) {
        var records = runtime.aiModelAuthority().read(selected.tenant(), selected.principal(), name,
                kind, manage, selected.deadline(), selected.workflow()).orElseThrow(() ->
                    new EmbeddingRegistryAccessDeniedException(selected.principal(), operation, name.orElse("*")));
        var result = records.stream().map(MetaAiModelRegistry::decode).toList();
        selected.requireCurrent().run();
        selected.workflow().requireLive();
        return result;
    }

    @Override
    public void authorizeCreate(String name, UserIdentity user) {
        read(select(user), Optional.of(name), Optional.empty(), true, "CREATE");
    }

    @Override
    public AiModelAlterTarget prepareAlter(String name, UserIdentity user) {
        return read(select(user), Optional.of(name), Optional.empty(), true, "ALTER").stream().findFirst()
                .orElseThrow(() -> new ModelNotFoundException(name));
    }

    @Override
    public void create(AiModelCatalogDescriptor model, UserIdentity user) {
        if (model.version() != 0) throw new IllegalArgumentException("A new model must have version zero");
        publish(select(user), model, UUID.randomUUID(), Optional.empty());
    }

    @Override
    public AiModelCatalogDescriptor alter(AiModelAlterTarget target, AiModelCatalogDescriptor replacement,
                                          UserIdentity user) {
        AiModelRevision.requireValidReplacement(target.descriptor().name(), target.descriptor(),
                replacement, target.descriptor().version());
        publish(select(user), replacement, UUID.fromString(target.incarnationId()),
                Optional.of(target.descriptor()));
        return replacement;
    }

    private void publish(Selection selected, AiModelCatalogDescriptor model, UUID incarnation,
                         Optional<AiModelCatalogDescriptor> previous) {
        var row = encode(selected.tenant(), model, incarnation);
        var original = previous.map(value -> encode(selected.tenant(), value, incarnation));
        var actor = runtime.sourceActor(selected.deadline());
        selected.requireCurrent().run();
        var result = runtime.aiModelAuthority().publish(selected.principal(), row, original, actor,
                selected.deadline(), selected.workflow());
        switch (result) {
            case APPLIED -> selected.workflow().requireLive();
            case DENIED -> throw new EmbeddingRegistryAccessDeniedException(
                    selected.principal(), previous.isPresent() ? "ALTER" : "CREATE", model.name());
            case CONFLICT -> {
                if (previous.isEmpty()) throw new ModelAlreadyExistsException(model.name());
                var current = read(selected, Optional.of(model.name()), Optional.empty(), true, "ALTER")
                        .stream().findFirst().orElseThrow(() -> new ModelNotFoundException(model.name()));
                throw new VersionConflictException(model.name(), previous.orElseThrow().version(),
                        current.descriptor().version());
            }
            default -> throw new IllegalStateException("Model publication was not confirmed");
        }
    }

    @Override
    public Optional<AiModelCatalogDescriptor> find(String name, UserIdentity user) {
        return read(select(user), Optional.of(name), Optional.empty(), false, "FIND").stream()
                .map(AiModelAlterTarget::descriptor).findFirst();
    }

    @Override
    public List<AiModelCatalogDescriptor> listAll(UserIdentity user) {
        return read(select(user), Optional.empty(), Optional.empty(), false, "SHOW").stream()
                .map(AiModelAlterTarget::descriptor).toList();
    }

    static ModelKind protoKind(AiModelKind kind) {
        return switch (Objects.requireNonNull(kind, "kind")) {
            case AI_COMPLETE -> ModelKind.MODEL_KIND_AI_COMPLETE;
            case MULTIMODAL -> ModelKind.MODEL_KIND_MULTIMODAL;
            case EMBEDDING -> throw new IllegalArgumentException("Embedding models use the embedding registry");
        };
    }

    static AiModelKind apiKind(ModelKind kind) {
        return switch (Objects.requireNonNull(kind, "kind")) {
            case MODEL_KIND_AI_COMPLETE -> AiModelKind.AI_COMPLETE;
            case MODEL_KIND_MULTIMODAL -> AiModelKind.MULTIMODAL;
            default -> throw new IllegalArgumentException("Model row is not a native AI model kind");
        };
    }

    static org.pangrova.protocol.meta.v1.AiModelRevision encode(
            String tenant, AiModelCatalogDescriptor model, UUID incarnation) {
        if (!model.isDeploymentBound()) throw new IllegalArgumentException("Missing model deployment fence");
        if (!model.apiKeySecret().isEmpty()) SecretReference.parse(model.apiKeySecret());
        if (incarnation.getMostSignificantBits() == 0 && incarnation.getLeastSignificantBits() == 0) {
            throw new IllegalArgumentException("Missing model incarnation");
        }
        var id = ByteBuffer.allocate(2 * Long.BYTES).putLong(incarnation.getMostSignificantBits())
                .putLong(incarnation.getLeastSignificantBits()).array();
        var builder = org.pangrova.protocol.meta.v1.AiModelRevision.newBuilder()
                .setTenant(tenant).setName(model.name()).setKind(protoKind(model.kind()))
                .setIncarnation(ByteString.copyFrom(id)).setVersion(model.version())
                .setProvider(model.provider()).setModel(model.model()).setEndpoint(model.endpoint())
                .setCredentialReference(model.apiKeySecret())
                .addAllCapabilities(model.capabilities())
                .setMaxOutputTokens(model.maxOutputTokens())
                .setMaxMediaBytes(model.maxMediaBytes())
                .setMaxBatch(model.maxBatchSize()).setMaxRps(model.maxRequestsPerSecond())
                .setDeploymentVersion(model.deploymentVersion())
                .setDeploymentSignature(ByteString.copyFrom(HexFormat.of().parseHex(model.deploymentSignatureSha256())));
        return builder.build();
    }

    static AiModelAlterTarget decode(org.pangrova.protocol.meta.v1.AiModelRevision row) {
        if (row.getIncarnation().size() != 16) {
            throw new IllegalArgumentException("Invalid model incarnation");
        }
        var bytes = row.getIncarnation().asReadOnlyByteBuffer();
        var incarnation = new UUID(bytes.getLong(), bytes.getLong());
        var model = new AiModelCatalogDescriptor(row.getName(), apiKind(row.getKind()),
                new AiModelCatalogDescriptor.ProviderRoute(row.getProvider(), row.getEndpoint(),
                        row.getCredentialReference()),
                new AiModelCatalogDescriptor.GenerationContract(row.getModel(), row.getCapabilitiesList(),
                        row.getMaxOutputTokens(), row.getMaxMediaBytes()),
                new AiModelCatalogDescriptor.ServingLimits(row.getMaxBatch(), row.getMaxRps()),
                row.getVersion(), new AiModelCatalogDescriptor.DeploymentFence(row.getDeploymentVersion(),
                        HexFormat.of().formatHex(row.getDeploymentSignature().toByteArray())));
        return new AiModelAlterTarget(model, incarnation.toString());
    }
}
