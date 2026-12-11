package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.statement.IcebergWorkerStageOperations;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

/** Joins existing catalog, plugin and original-task authorities only for exact independently qualified revisions. */
@Internal
public final class IcebergCompactionCatalogs {
    private record Key(SourceCatalogDeployment deployment, String tenant) {}

    private record Current(CatalogDescriptor descriptor, IcebergCompactionQualification qualification,
            SourceCatalogDeclaration declaration) {}

    private final Map<Key, IcebergCompactionQualification> scopes;
    private final Function<String, Optional<CatalogDescriptor>> currentCatalog;
    private final PluginConnectorHandleFactory plugins;
    private final Function<SourceCatalogDeployment, IcebergCompactionAdmission.WorkerAccess> stageOwner;
    private final SecretResolver secrets;
    private final BiFunction<SourceCatalogDeployment, IcebergCompactionAdmission.FinalPublicationVerifier,
            IcebergCompactionAdmission.Provider> owner;

    /** Construct only for the deployment-supplied exact scopes, using the role already owned by this host. */
    public IcebergCompactionCatalogs(List<IcebergCompactionQualification> scopes,
            Function<String, Optional<CatalogDescriptor>> currentCatalog, PluginConnectorHandleFactory plugins,
            SecretResolver secrets,
            BiFunction<SourceCatalogDeployment, IcebergCompactionAdmission.FinalPublicationVerifier,
                    IcebergCompactionAdmission.Provider> owner,
            Function<SourceCatalogDeployment, IcebergCompactionAdmission.WorkerAccess> stageOwner) {
        this.scopes = scopes.stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                scope -> key(scope.catalog(), scope.tenant()), Function.identity()));
        this.currentCatalog = requireNonNull(currentCatalog);
        this.plugins = requireNonNull(plugins);
        this.secrets = requireNonNull(secrets);
        this.owner = requireNonNull(owner);
        this.stageOwner = requireNonNull(stageOwner);
    }

    private static Key key(CatalogExecutionBinding binding, String tenant) {
        return new Key(new SourceCatalogDeployment(binding.getCatalogName(),
                binding.getCatalogIncarnationId(), binding.getCatalogRevision()), tenant);
    }

    private boolean admits(CatalogExecutionBinding binding, String tenant) {
        var qualified = scopes.get(key(binding, tenant));
        return qualified != null && qualified.catalog().equals(binding);
    }

    private Current current(CatalogExecutionBinding binding, String tenant) {
        var key = key(binding, tenant);
        var descriptor = currentCatalog.apply(key.deployment().catalog()).orElseThrow(
                () -> new IllegalStateException("Original Iceberg catalog is no longer active"));
        if (!admits(binding, tenant) || descriptor.state() != CatalogState.ACTIVE
                || descriptor.deploymentUse() != CatalogDeploymentUse.SERVING
                || !CatalogExecutionBindingFactory.from(descriptor).equals(binding)
                || (!descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant))) {
            throw new IllegalStateException("No independent qualification for this exact Iceberg deployment");
        }
        return new Current(descriptor, scopes.get(key), new SourceCatalogDeclaration(key.deployment(),
                descriptor.provider(), descriptor.properties(), descriptor.allowedTenants(),
                descriptor.storageContract()));
    }

    /** Refine the existing finite grant for a format-recognized sorted group only. */
    public WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants(
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy original) {
        return (worker, security, work) -> {
            var existing = original.grant(worker, security, work);
            if (existing.isEmpty() || !ConnectorFormat.ICEBERG.connectorId().equals(
                    work.catalog().getConnectorProvider())) {
                return existing;
            }
            var tenant = security.getTenantId();
            if (!admits(work.catalog(), tenant) || worker.workerExecutionIdentity() == null) return Optional.empty();
            var fixed = current(work.catalog(), tenant);
            var service = plugins.acquireService(fixed.declaration().provider(), IcebergCompactionPlanningFormat.class);
            if (service.isEmpty()) return Optional.empty();
            try (var owner = service.orElseThrow()) {
                var kind = owner.call(format -> format.groupKind(work.attempt().group()));
                if (kind == IcebergCompactionPlanningFormat.GroupKind.ORDINARY) {
                    return existing.filter(grant -> !grant.hasCompactionNativeSort());
                }
                if (kind != IcebergCompactionPlanningFormat.GroupKind.NATIVE_SORT) return Optional.empty();
                var peer = new IcebergCompactionQualification.Peer(worker.workerId(), worker.workerExecutionIdentity());
                return sortedGrant(existing.orElseThrow(), fixed.qualification().nativeSort().get(peer),
                        worker.availableMemoryBytes());
            }
        };
    }

    static Optional<StageResourceGrant> sortedGrant(StageResourceGrant existing,
            org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget budget, long available) {
        if (budget == null || existing.hasCompactionNativeSort()) return Optional.empty();
        long nativeBytes = Math.addExact(budget.hostArrowBytes(), budget.veloxMemoryBytes());
        if (nativeBytes > available || existing.getJvmHeapBytes() > available - nativeBytes) return Optional.empty();
        var exact = existing.toBuilder().setNativeMemoryBytes(nativeBytes)
                .setCompactionNativeSort(budget.toWire()).build();
        budget.requireWithin(exact);
        return Optional.of(exact);
    }

    /** Narrow the existing deployment policy; its independent Worker resource grants remain required. */
    public WorkerCompactionRunHost.Policy policy(WorkerCompactionRunHost.Policy original) {
        return new WorkerCompactionRunHost.Policy() {
            @Override public Optional<WorkerCompactionRunHost.Limits> qualify(WorkerCompactionRunHost.Target target) {
                if (ConnectorFormat.ICEBERG.formatName().equals(target.physical().format()) && !target.qualifiesCatalog(
                        IcebergCompactionCatalogs.this::admits)) {
                    return Optional.empty();
                }
                return original.qualify(target);
            }

            @Override public Optional<WorkerCompactionRunHost.RecordedPlanner> recordedPlanner(
                    WorkerCompactionRunHost.Target target) {
                if (!ConnectorFormat.ICEBERG.formatName().equals(target.physical().format())) {
                    return original.recordedPlanner(target);
                }
                if (!target.qualifiesCatalog(IcebergCompactionCatalogs.this::admits)) {
                    return Optional.empty();
                }
                return Optional.of((request, checkpoint) -> {
                    checkpoint.run();
                    var fixed = current(request.catalog(), request.tenant());
                    var artifact = artifact(fixed, request.tenant());
                    var authority = owner.apply(fixed.declaration().deployment(), artifact);
                    return artifact.recordedPlanner(fixed.declaration(), authority).open(request, checkpoint);
                });
            }
        };
    }

    /** Resolve only the issued stage on this host; its per-command scope does not include publication. */
    public IcebergWorkerStageOperations operations(IssuedCompactionStages issued) {
        return new IcebergWorkerStageOperations(issued, (deployment, tenant) -> request -> {
            var fixed = current(request.catalogBinding(), tenant);
            if (!fixed.declaration().deployment().equals(deployment)) {
                throw new IllegalArgumentException("Iceberg stage differs from its qualified scope");
            }
            // Stage-only host never obtains a publication verifier or Coordinator credentials.
            return stageOwner.apply(deployment).openIssuedStage(request);
        }, source -> {
            var tenant = source.request().key().tenant();
            var fixed = current(source.request().catalogBinding(), tenant);
            if (!fixed.declaration().equals(source.declaration())) {
                throw new IllegalStateException("Recorded Iceberg catalog declaration changed");
            }
            var budget = fixed.qualification().metadata();
            var groups = new IcebergOriginalStageGroups(plugins, resolved(fixed.descriptor(), tenant),
                    budget.windowBytes(), budget.readStreams());
            return groups.open(source);
        });
    }

    private Map<String, String> resolved(CatalogDescriptor descriptor, String tenant) {
        var storage = plugins.sealForPublication(descriptor).storageContract();
        CatalogStorageRoutingContract.validateRaw(storage, descriptor.properties());
        var properties = new java.util.HashMap<String, String>();
        descriptor.providerProperties().forEach((key, value) ->
                properties.put(key, SecretTemplates.resolve(secrets, value, tenant)));
        CatalogStorageRoutingContract.validateResolved(storage, descriptor.properties(), properties);
        return Map.copyOf(properties);
    }

    private IcebergCompactionFinalizationArtifact artifact(Current fixed, String tenant) {
        return new IcebergCompactionFinalizationArtifact(plugins, resolved(fixed.descriptor(), tenant),
                fixed.qualification().metadata());
    }
}
