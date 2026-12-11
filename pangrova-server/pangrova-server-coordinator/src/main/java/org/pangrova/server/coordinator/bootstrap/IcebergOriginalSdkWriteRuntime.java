package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.coordinator.enums.WriteRecoveryOutcome;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange;
import org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.authority.OriginalSdkWritePlan;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads;
import org.pangrova.persistence.catalog.postgresql.source.JdbcWriteCommitObjectAuthority;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.dispatch.StatementExecutionContext;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Function;

/** Original durable host role; all SDK classes and physical metadata authoring stay in the private plugin. */
final class IcebergOriginalSdkWriteRuntime implements OriginalSdkWriteRuntime {
    private final IcebergOriginalSdkWriteDeployment deployment;
    private final PluginConnectorHandleFactory plugins;
    private final org.pangrova.security.api.secret.SecretResolver secrets;
    private final CurrentModelAuthority models;
    private final DataSource data;
    private final Function<String, Optional<CatalogDescriptor>> catalogs;
    private final JdbcExecutionAnchorStore owners;
    private final JdbcIcebergOriginalWriteReads reads;

    IcebergOriginalSdkWriteRuntime(IcebergOriginalSdkWriteDeployment deployment,
            PluginConnectorHandleFactory plugins, org.pangrova.security.api.secret.SecretResolver secrets,
            CurrentModelAuthority models, DataSource data, Function<String, Optional<CatalogDescriptor>> catalogs) {
        this.deployment = Objects.requireNonNull(deployment);
        this.plugins = Objects.requireNonNull(plugins);
        this.secrets = Objects.requireNonNull(secrets);
        this.models = Objects.requireNonNull(models);
        this.data = Objects.requireNonNull(data);
        this.catalogs = Objects.requireNonNull(catalogs);
        owners = new JdbcExecutionAnchorStore(data);
        reads = new JdbcIcebergOriginalWriteReads(data);
    }

    @Override
    public boolean qualifies(CatalogDescriptor catalog, String tenant) {
        return tenant != null && !tenant.isBlank() && "iceberg".equals(catalog.provider())
                && catalog.state() == CatalogState.ACTIVE && catalog.deploymentUse() == CatalogDeploymentUse.SERVING
                && (catalog.allowedTenants().isEmpty() || catalog.allowedTenants().contains(tenant))
                && deployment.qualification().test(CatalogExecutionBindingFactory.from(catalog), tenant);
    }

    @Override public boolean supportsCreate(CatalogDescriptor catalog, String tenant) { return false; }

    @Override
    public OriginalSdkWritePlan prepare(ExecutionAnchor owner, String tenant, CatalogDescriptor descriptor,
            ConnectorOutputTableHandle handle, WriteOutputBinding output) {
        var current = current(descriptor, tenant);
        var selected = parent(current, tenant, handle, OptionalLong.empty());
        return new OriginalSdkWritePlan(owner, tenant, output.toByteString(), request ->
                unchecked(format -> format.allocateWorker(request, selected.declaration(), selected.parent())));
    }

    IcebergOriginalReadExchange readExchange(Function<String, SubmitTaskRequest> requests,
            Function<String, String> workers) {
        return new IcebergOriginalReadExchange(requests, workers, this::reopenTask, reads,
                deployment.cdcQualified() ? Optional.of(this::reopenCdcTask) : Optional.empty());
    }

    private OriginalSdkWriteAdmission.Iceberg reopenTask(TaskRequest task) {
        var output = task.getExecutionOptions().getWrite().getOutputBinding();
        if (!output.hasConnector()) throw new IllegalArgumentException("Original Iceberg task has no connector output");
        var binding = output.getConnector().getCatalog();
        var tenant = task.getSecurity().getTenantId();
        var descriptor = catalogs.apply(binding.getCatalogName()).orElseThrow();
        var current = current(descriptor, tenant);
        if (!CatalogExecutionBindingFactory.from(current).equals(binding)) {
            throw new IllegalArgumentException("Original Iceberg task differs from its exact catalog revision");
        }
        return unchecked(format -> format.reopenWorker(task, declaration(current)));
    }

    long cdcSpoolLimit() { return deployment.cdcQualified() ? deployment.spoolLimit() : 0L; }

    boolean canPublishCdc(String catalog, String tenant, ConnectorOutputTableHandle handle) {
        return deployment.cdcQualified() && handle.requiresOriginalSdkPublication()
                && java.util.List.of("INSERT", "MERGE").contains(handle.writeMode())
                && catalogs.apply(catalog).filter(descriptor -> qualifies(descriptor, tenant)).isPresent();
    }

    boolean qualifiedCdcTask(TaskRequest request) {
        if (!deployment.cdcQualified()
                || request.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST
                || !request.getCdcIngest().getWrite().hasConnector()) return false;
        var binding = request.getCdcIngest().getWrite().getConnector().getCatalog();
        return catalogs.apply(binding.getCatalogName()).filter(descriptor ->
                qualifies(descriptor, request.getSecurity().getTenantId())
                        && CatalogExecutionBindingFactory.from(descriptor).equals(binding)).isPresent()
                && unchecked(format -> format.recognizesCdc(request));
    }

    void commitCdc(ExecutionAnchor owner, ConnectorOutputTableHandle output, WriteCommitEntry intent) {
        var descriptor = catalogs.apply(intent.catalogName()).orElseThrow();
        if (!canPublishCdc(intent.catalogName(), intent.tenantId(), output)
                || intent.cdcSource() == null || !sameOwner(owner, intent)) {
            throw new IllegalStateException("Original Iceberg CDC publication role or owner differs");
        }
        publish(owner, descriptor, output, intent);
    }

    Optional<OriginalSdkWriteAdmission> originalCdc(TaskRequest request) {
        if (!deployment.cdcQualified() || !request.getCdcIngest().getWrite().hasConnector()) return Optional.empty();
        var binding = request.getCdcIngest().getWrite().getConnector().getCatalog();
        var tenant = request.getSecurity().getTenantId();
        var descriptor = catalogs.apply(binding.getCatalogName()).orElse(null);
        if (descriptor == null || !qualifies(descriptor, tenant)) return Optional.empty();
        var selected = current(descriptor, tenant);
        if (!CatalogExecutionBindingFactory.from(selected).equals(binding)) {
            throw new IllegalArgumentException("Original Iceberg CDC task differs from its exact catalog revision");
        }
        return unchecked(format -> format.recognizesCdc(request)
                ? Optional.of(format.reopenCdcWorker(request, declaration(selected))) : Optional.empty());
    }

    private OriginalSdkWriteAdmission.IcebergCdc reopenCdcTask(TaskRequest task) {
        return (OriginalSdkWriteAdmission.IcebergCdc) originalCdc(task).orElseThrow(
                () -> new IllegalArgumentException("Original Iceberg CDC Coordinator role not qualified"));
    }

    @Override public void create(CatalogDescriptor catalog, StatementExecutionContext context) {
        throw new UnsupportedOperationException("Original Iceberg role does not replace ordinary CREATE");
    }

    @Override
    public CommittedWrite commit(ExecutionAnchor owner, CatalogDescriptor descriptor,
            ConnectorOutputTableHandle handle, WriteCommitEntry intent) {
        if (!sameOwner(owner, intent)) {
            throw new IllegalArgumentException("Original Iceberg commit differs from its admitted execution owner");
        }
        return publish(owner, descriptor, handle, intent);
    }

    @Override
    public boolean supportsCdcRecovery(CatalogDescriptor descriptor, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent) {
        if (!qualifies(descriptor, intent.tenantId()) || !canPublishCdc(descriptor.name(), intent.tenantId(), handle)
                || intent.copyFile() != null || intent.cdcSource() == null || intent.fragments().size() != 1
                || intent.cdcSource().ranges().size() != 1 || intent.cdcSource().physicalSource().isEmpty()) {
            return false;
        }
        var receipt = org.pangrova.protocol.catalog.IcebergCdcWorkerWriteReceipt.decode(intent.fragments().get(0));
        receipt.requireSource(intent.cdcSource(), intent.writeOutputBinding());
        receipt.requireOperation(intent.writeMode());
        return true;
    }

    @Override
    public WriteRecoveryOutcome recover(CatalogDescriptor descriptor, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent, long claimedToken) {
        if (intent.cdcSource() != null && !supportsCdcRecovery(descriptor, handle, intent)) {
            return WriteRecoveryOutcome.QUARANTINED;
        }
        var owner = owners.current(intent.queryId()).orElse(null);
        if (owner == null || claimedToken != owner.fencingToken()
                || owner.fencingToken() < intent.executionFencingToken()
                || owner.fencingToken() == intent.executionFencingToken() && !sameOwner(owner, intent)) {
            return WriteRecoveryOutcome.DEFERRED;
        }
        publish(owner, descriptor, handle, intent);
        return WriteRecoveryOutcome.COMMITTED;
    }

    private CommittedWrite publish(ExecutionAnchor owner, CatalogDescriptor descriptor,
            ConnectorOutputTableHandle handle, WriteCommitEntry intent) {
        var current = current(descriptor, intent.tenantId());
        boolean cdc = intent.cdcSource() != null;
        if (!handle.writeMode().equals(intent.writeMode()) || intent.copyFile() != null
                || cdc && !canPublishCdc(intent.catalogName(), intent.tenantId(), handle)
                || !current.name().equals(intent.catalogName())) {
            throw new IllegalArgumentException("Original Iceberg intent differs from its bound ordinary operation");
        }
        var selected = parent(current, intent.tenantId(), handle, OptionalLong.of(intent.baseSnapshotId()));
        var source = selected.parent();
        var identity = source.identity();
        var metadata = source.metadata();
        var target = handle.targetTable().orElseThrow();
        var plan = new CatalogWriteObjectReservation.Plan(intent.queryId(), intent.commitFingerprint(),
                selected.declaration().deployment(), intent.tenantId(), target.schema(), target.table(),
                selected.controlTableId(), identity.tableUuid(), identity.snapshot(), metadata.revision().provider(),
                new CatalogObjectMembership.Scope(metadata.revision().scopeSha256(), identity.tableRoot()));
        var original = IcebergOriginalWriteIntent.of(intent.catalogName(), intent.tableName(), intent.writeMode(),
                intent.commitContext(), intent.fragments());
        var resolved = resolve(current, intent.tenantId());
        var host = ConnectorServiceLease.captureHostContext();
        try (var sdk = acquireFormat()) {
            var authority = new JdbcWriteCommitObjectAuthority(data, selected.declaration().deployment(),
                    new JdbcWriteCommitObjectAuthority.Security(new JdbcExecutionTransactionFence(),
                            models, CoordinatorTableWriteAuthority.create(),
                            (entry, declaration, bound, uri) -> unchecked(sdk, format -> {
                                requireIntent(entry, original);
                                format.verifyPlan(original, declaration, bound, uri);
                                return null;
                            }),
                            (entry, declaration, bound, request, members) -> call(sdk, format -> {
                                requireIntent(entry, original);
                                return format.verifyPublication(
                                        original, declaration, bound, request, members, resolved);
                            })));
            if (cdc && emptyCdc(original)) {
                authority.commitEmptyIssuedIcebergCdc(owner, plan, identity.metadataUri(),
                        (entry, declaration, bound, uri) -> unchecked(sdk, format -> {
                            requireIntent(entry, original);
                            format.verifyEmptyCdc(original, declaration, bound);
                            return null;
                        }));
            } else {
                authority.writeIssuedIceberg(owner, plan, identity.metadataUri(),
                    (bound, slot) -> call(sdk, format -> {
                        format.recoverAcknowledged(selected.declaration(), resolved,
                                new IcebergOriginalSlotPort(host, bound), slot);
                        return null;
                    }),
                    (entry, declaration, bound, base, admitted) -> call(sdk, format -> {
                        requireIntent(entry, original);
                        return format.prepare(original, declaration, new IcebergOriginalSlotPort(host, bound),
                                base, admitted, resolved, deployment.drafts(), deployment.spoolLimit());
                    }));
            }
            // Only after the actual accepted CAS, count the same proved official SDK winners.
            return unchecked(sdk, format -> format.committedWrite(original));
        } catch (IOException failure) {
            throw new IllegalStateException("Original Iceberg durable publication is unconfirmed", failure);
        }
    }

    private static boolean emptyCdc(IcebergOriginalWriteIntent original) {
        if (original.fragments().size() != 1) {
            throw new IllegalArgumentException("Original Iceberg CDC requires one exact range");
        }
        return org.pangrova.protocol.catalog.IcebergCdcWorkerWriteReceipt.decode(
                original.fragments().get(0)).outputs().isEmpty();
    }

    private static void requireIntent(WriteCommitEntry entry, IcebergOriginalWriteIntent expected) {
        if (!entry.commitFingerprint().equals(expected.commitFingerprint())
                || !entry.queryId().equals(expected.queryId())
                || !entry.tenantId().equals(expected.tenantId()) || !entry.catalogName().equals(expected.catalogName())
                || !entry.tableName().equals(expected.tableName()) || !entry.principal().equals(expected.principal())
                || !entry.writeMode().equals(expected.writeMode())
                || entry.baseSnapshotId() != expected.baseSnapshotId()
                || !entry.authorizationReceipt().equals(expected.authorizationReceipt())
                || !Objects.equals(entry.cdcSource(), expected.cdcSource())
                || !Objects.equals(entry.copyFile(), expected.copyFile())
                || !java.util.Arrays.equals(entry.writeOutputBinding(), expected.writeOutputBinding())) {
            throw new IllegalStateException("Original Iceberg publication journal changed");
        }
    }

    private JdbcIcebergOriginalWriteReads.Prepared parent(CatalogDescriptor descriptor, String tenant,
            ConnectorOutputTableHandle handle, OptionalLong snapshot) {
        if (!handle.requiresOriginalSdkPublication()
                || !java.util.List.of("INSERT", "OVERWRITE").contains(handle.writeMode())) {
            throw new IllegalArgumentException("Expected typed original Iceberg output");
        }
        var table = handle.targetTable().orElseThrow();
        var identity = handle.tableIdentity().filter(value -> "ICEBERG".equals(value.format())).orElseThrow();
        var selected = reads.parent(declaration(descriptor).deployment(), new SourceTableKey(tenant, table), snapshot);
        var observed = selected.parent().identity();
        if (!observed.tableUuid().equals(UUID.fromString(identity.formatTableUuid()))
                || !observed.tableRoot().equals(identity.location())
                || handle.writeBaseSnapshotId().orElseThrow() != observed.snapshot()) {
            throw new IllegalArgumentException("Original Iceberg output differs from its accepted immutable parent");
        }
        return selected;
    }

    private CatalogDescriptor current(CatalogDescriptor descriptor, String tenant) {
        var actual = catalogs.apply(descriptor.name()).orElseThrow();
        if (!qualifies(actual, tenant)
                || !CatalogExecutionBindingFactory.from(actual)
                        .equals(CatalogExecutionBindingFactory.from(descriptor))) {
            throw new IllegalStateException("No independent qualification for the original Iceberg deployment");
        }
        return actual;
    }

    private static SourceCatalogDeclaration declaration(CatalogDescriptor descriptor) {
        return new SourceCatalogDeclaration(new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision()), descriptor.provider(), descriptor.properties(), descriptor.allowedTenants(),
                descriptor.storageContract());
    }

    private Map<String, String> resolve(CatalogDescriptor descriptor, String tenant) {
        var storage = plugins.sealForPublication(descriptor).storageContract();
        org.pangrova.protocol.catalog.CatalogStorageRoutingContract.validateRaw(storage, descriptor.properties());
        var properties = new java.util.HashMap<String, String>();
        descriptor.providerProperties().forEach((key, value) ->
                properties.put(key, org.pangrova.security.secret.resolution.SecretTemplates.resolve(
                        secrets, value, tenant)));
        org.pangrova.protocol.catalog.CatalogStorageRoutingContract.validateResolved(
                storage, descriptor.properties(), properties);
        return Map.copyOf(properties);
    }

    private <T> T unchecked(FormatCall<T> operation) {
        try (var sdk = acquireFormat()) {
            return unchecked(sdk, operation);
        }
    }

    private static <T> T unchecked(ConnectorServiceLease<IcebergOriginalSdkWriteFormat> sdk,
            FormatCall<T> operation) {
        try {
            return call(sdk, operation);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private ConnectorServiceLease<IcebergOriginalSdkWriteFormat> acquireFormat() {
        var lease = plugins.acquireService("iceberg", IcebergOriginalSdkWriteFormat.class).orElseThrow(
                () -> new IllegalStateException("No installed private original Iceberg SDK service"));
        try {
            if (lease.call(format -> format.getClass().getClassLoader()) == getClass().getClassLoader()) {
                throw new IllegalStateException("Original Iceberg requires its independent private plugin");
            }
            return lease;
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, lease);
            throw failure;
        }
    }

    private static <T> T call(ConnectorServiceLease<IcebergOriginalSdkWriteFormat> sdk,
            FormatCall<T> operation) throws IOException {
        try {
            return sdk.call(format -> {
                try {
                    return operation.apply(format);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    private static boolean sameOwner(ExecutionAnchor owner, WriteCommitEntry intent) {
        return owner.executionId().equals(intent.queryId()) && owner.ownerId().equals(intent.ownerId())
                && owner.ownerIncarnation().equals(intent.ownerIncarnation())
                && owner.fencingToken() == intent.executionFencingToken();
    }

    @FunctionalInterface
    private interface FormatCall<T> {
        T apply(IcebergOriginalSdkWriteFormat format) throws IOException;
    }
}
