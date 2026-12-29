package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;
import org.pangrova.ai.control.embedding.EmbeddingModelAlterTarget;
import org.pangrova.ai.control.embedding.EmbeddingModelRegistry;
import org.pangrova.ai.control.embedding.EmbeddingModelRevision;
import org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException;
import org.pangrova.ai.control.exception.ModelAlreadyExistsException;
import org.pangrova.ai.control.exception.ModelDropUnavailableException;
import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.ai.control.exception.VersionConflictException;
import org.pangrova.metastore.client.MetaCallDeadline;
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

/** Tenant-qualified access to the model registry. A mutation rechecks current grants at apply time. */
final class MetaEmbeddingRegistry implements EmbeddingModelRegistry {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;

    MetaEmbeddingRegistry(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "Embedding models require MetaServer");
    }

    private record Selection(String principal, String tenant, Instant deadline,
                             MetaCallDeadline workflow, Runnable requireCurrent) {}

    private Selection select(UserIdentity user) {
        Objects.requireNonNull(user, "Authenticated embedding principal required");
        Instant deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var membership = new MetaTenantMembership(runtime.sourceCatalogAuthority(), runtime::requireConfirmedReady)
                .resolve(user.principal(), user.attributes().get("tenant_id"),
                        OptionalLong.empty(), deadline, workflow);
        return new Selection(user.principal(), membership.active().tenant(), deadline,
                workflow, membership.requireCurrent());
    }

    private List<EmbeddingModelAlterTarget> read(Selection selected, Optional<String> name, boolean manage,
                                                 String operation) {
        var records = runtime.embeddingAuthority().read(selected.tenant(), selected.principal(), name,
                manage, selected.deadline(), selected.workflow()).orElseThrow(() ->
                    new EmbeddingRegistryAccessDeniedException(selected.principal(), operation, name.orElse("*")));
        var result = records.stream().map(MetaEmbeddingRegistry::decode).toList();
        selected.requireCurrent().run();
        selected.workflow().requireLive();
        return result;
    }

    void authorize(String name, UserIdentity user, boolean manage) {
        read(select(user), Optional.of(name), manage, manage ? "MANAGE_MODEL" : "USAGE_MODEL");
    }

    @Override
    public void authorizeCreate(String name, UserIdentity user) {
        read(select(user), Optional.of(name), true, "CREATE");
    }

    @Override
    public EmbeddingModelAlterTarget prepareAlter(String name, UserIdentity user) {
        return read(select(user), Optional.of(name), true, "ALTER").stream().findFirst()
                .orElseThrow(() -> new ModelNotFoundException(name));
    }

    @Override
    public void create(EmbeddingModelDescriptor model, UserIdentity user) {
        if (model.version() != 0) throw new IllegalArgumentException("A new model must have version zero");
        publish(select(user), model, UUID.randomUUID(), Optional.empty());
    }

    @Override
    public EmbeddingModelDescriptor alter(EmbeddingModelAlterTarget target, EmbeddingModelDescriptor replacement,
                                          UserIdentity user) {
        EmbeddingModelRevision.requireValidReplacement(target.descriptor().name(), target.descriptor(),
                replacement, target.descriptor().version());
        publish(select(user), replacement, UUID.fromString(target.incarnationId()), Optional.of(target.descriptor()));
        return replacement;
    }

    private void publish(Selection selected, EmbeddingModelDescriptor model, UUID incarnation,
                         Optional<EmbeddingModelDescriptor> previous) {
        var row = encode(selected.tenant(), model, incarnation);
        var original = previous.map(value -> encode(selected.tenant(), value, incarnation));
        var actor = runtime.sourceActor(selected.deadline());
        selected.requireCurrent().run();
        var result = runtime.embeddingAuthority().publish(selected.principal(), row, original, actor,
                selected.deadline(), selected.workflow());
        switch (result) {
            case APPLIED -> selected.workflow().requireLive();
            case DENIED -> throw new EmbeddingRegistryAccessDeniedException(
                    selected.principal(), previous.isPresent() ? "ALTER" : "CREATE", model.name());
            case CONFLICT -> {
                if (previous.isEmpty()) throw new ModelAlreadyExistsException(model.name());
                var current = read(selected, Optional.of(model.name()), true, "ALTER").stream().findFirst()
                        .orElseThrow(() -> new ModelNotFoundException(model.name()));
                throw new VersionConflictException(model.name(), previous.orElseThrow().version(),
                        current.descriptor().version());
            }
            default -> throw new IllegalStateException("Model publication was not confirmed");
        }
    }

    @Override
    public void drop(String name, boolean cascade, UserIdentity user) {
        var selected = select(user);
        var dependency = runtime.embeddingAuthority().managedReference(selected.tenant(), selected.principal(),
                name, selected.deadline(), selected.workflow()).orElseThrow(() ->
                        new EmbeddingRegistryAccessDeniedException(selected.principal(), "DROP", name));
        selected.requireCurrent().run();
        selected.workflow().requireLive();
        throw switch (dependency) {
            case ABSENT_MODEL -> new ModelNotFoundException(name);
            case MANAGED_ICEBERG -> ModelDropUnavailableException.referenced(name);
            case UNPROVEN -> new ModelDropUnavailableException(name);
        };
    }

    @Override
    public Optional<EmbeddingModelDescriptor> find(String name, UserIdentity user) {
        return read(select(user), Optional.of(name), false, "FIND").stream()
                .map(EmbeddingModelAlterTarget::descriptor).findFirst();
    }

    @Override
    public List<EmbeddingModelDescriptor> listAll(UserIdentity user) {
        return read(select(user), Optional.empty(), false, "SHOW").stream()
                .map(EmbeddingModelAlterTarget::descriptor).toList();
    }

    static org.pangrova.protocol.meta.v1.EmbeddingModelRevision encode(
            String tenant, EmbeddingModelDescriptor model, UUID incarnation) {
        if (!model.isDeploymentBound()) throw new IllegalArgumentException("Missing model deployment fence");
        if (!model.apiKeySecret().isEmpty()) SecretReference.parse(model.apiKeySecret());
        var id = ByteBuffer.allocate(2 * Long.BYTES).putLong(incarnation.getMostSignificantBits())
                .putLong(incarnation.getLeastSignificantBits()).array();
        return org.pangrova.protocol.meta.v1.EmbeddingModelRevision.newBuilder()
                .setTenant(tenant).setName(model.name()).setIncarnation(ByteString.copyFrom(id))
                .setVersion(model.version()).setProvider(model.provider()).setEndpoint(model.endpoint())
                .setCredentialReference(model.apiKeySecret()).setDimension(model.dimension())
                .setQueryPrefix(model.queryPrefix()).setDocumentPrefix(model.documentPrefix())
                .setMaxBatch(model.maxBatchSize()).setMaxRps(model.maxRequestsPerSecond())
                .setDeploymentVersion(model.deploymentVersion())
                .setDeploymentSignature(ByteString.copyFrom(HexFormat.of().parseHex(model.deploymentSignatureSha256())))
                .build();
    }

    static EmbeddingModelAlterTarget decode(org.pangrova.protocol.meta.v1.EmbeddingModelRevision row) {
        var bytes = row.getIncarnation().asReadOnlyByteBuffer();
        var incarnation = new UUID(bytes.getLong(), bytes.getLong());
        var model = new EmbeddingModelDescriptor(row.getName(),
                new EmbeddingModelDescriptor.ProviderRoute(row.getProvider(), row.getEndpoint(),
                        row.getCredentialReference()),
                new EmbeddingModelDescriptor.EmbeddingContract(row.getDimension(), row.getQueryPrefix(),
                        row.getDocumentPrefix()),
                new EmbeddingModelDescriptor.ServingLimits(row.getMaxBatch(), row.getMaxRps()),
                row.getVersion(), new EmbeddingModelDescriptor.DeploymentFence(row.getDeploymentVersion(),
                        HexFormat.of().formatHex(row.getDeploymentSignature().toByteArray())));
        return new EmbeddingModelAlterTarget(model, incarnation.toString());
    }
}
