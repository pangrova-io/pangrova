package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.statement.IcebergWorkerStageOperations;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.table.api.enums.MaintenanceOperation;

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

    /** Already admitted original pages plus their publication owner, never a stage or redispatch capability. */
    public record Reopened(IcebergCompactionAdmission.PublicationInput input,
            IcebergCompactionAdmission.FinalAuthority authority, CompactionMaintenance.SettlementSource settlements) {
        public Reopened {
            requireNonNull(input);
            requireNonNull(authority);
            requireNonNull(settlements);
        }
    }

    /** The catalog must bind both successor grants at settlement and publication commit. */
    @FunctionalInterface
    public interface Recovery {
        Reopened reopen(CompactionPlanningRequest request, ExecutionAnchor claim, LeaseEntry lease,
                Runnable checkpoint, IcebergCompactionAdmission.FinalPublicationVerifier verifier);
    }

    private final Optional<Recovery> recovery;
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
        this(scopes, currentCatalog, plugins, secrets, owner, stageOwner, Optional.empty());
    }

    /** Only the catalog host with an explicit successor authority may reopen recorded work. */
    public IcebergCompactionCatalogs(List<IcebergCompactionQualification> scopes,
            Function<String, Optional<CatalogDescriptor>> currentCatalog, PluginConnectorHandleFactory plugins,
            SecretResolver secrets,
            BiFunction<SourceCatalogDeployment, IcebergCompactionAdmission.FinalPublicationVerifier,
                    IcebergCompactionAdmission.Provider> owner,
            Function<SourceCatalogDeployment, IcebergCompactionAdmission.WorkerAccess> stageOwner,
            Optional<Recovery> recovery) {
        this.recovery = requireNonNull(recovery);
        this.scopes = scopes.stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                scope -> key(scope.catalog(), scope.tenant()), Function.identity()));
        this.currentCatalog = requireNonNull(currentCatalog);
        this.plugins = requireNonNull(plugins);
        this.secrets = requireNonNull(secrets);
        this.owner = requireNonNull(owner);
        this.stageOwner = requireNonNull(stageOwner);
    }

    static IcebergCompactionCatalogs managed(List<IcebergCompactionQualification> scopes,
            Function<String, Optional<CatalogDescriptor>> currentCatalog, PluginConnectorHandleFactory plugins,
            SecretResolver secrets, MetaCompactionPages pages) {
        Function<SourceCatalogDeployment, CatalogDescriptor> resolve = deployment ->
                currentCatalog.apply(deployment.catalog()).filter(descriptor -> descriptor.state() == CatalogState.ACTIVE
                        && descriptor.deploymentUse() == CatalogDeploymentUse.SERVING
                        && deployment.equals(descriptor.sourceDeclaration().deployment()))
                        .orElseThrow(() -> new IllegalStateException("Original Iceberg deployment changed"));
        var runtime = pages.runtime();
        return new IcebergCompactionCatalogs(scopes, currentCatalog, plugins, secrets,
                (deployment, verifier) -> new MetaIcebergCompactionAuthority(runtime, resolve.apply(deployment),
                        secrets, pages, requireNonNull(verifier)),
                deployment -> new MetaIcebergCompactionAuthority(runtime, resolve.apply(deployment),
                        secrets, pages, null)::openIssuedStage,
                Optional.of((request, claim, lease, checkpoint, verifier) -> {
                    var fence = new MetaCompactionObjectSession.Recovery(claim, lease, checkpoint);
                    return new MetaIcebergCompactionAuthority(runtime, resolve.apply(request.deployment()),
                            secrets, pages, requireNonNull(verifier), Optional.of(fence)).reopen(request);
                }));
    }

    private static Key key(CatalogExecutionBinding binding, String tenant) {
        return new Key(new SourceCatalogDeployment(binding.getCatalogName(),
                binding.getCatalogIncarnationId(), binding.getCatalogRevision()), tenant);
    }

    private boolean admits(CatalogExecutionBinding binding, String tenant) {
        var qualified = scopes.get(key(binding, tenant));
        return qualified != null && qualified.matchesCatalog(binding);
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
        return new Current(descriptor, scopes.get(key), descriptor.sourceDeclaration());
    }

    /** Refine the existing finite grant for a format-recognized sorted group only. */
    public WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants(
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy original) {
        return new IcebergPlacementGrants(original, (security, work) -> {
            var tenant = security.getTenantId();
            if (!admits(work.catalog(), tenant)) return IcebergPlacementGrants.Group.unavailable();
            var fixed = current(work.catalog(), tenant);
            var service = plugins.acquireService(fixed.declaration().provider(), IcebergCompactionPlanningFormat.class);
            if (service.isEmpty()) return IcebergPlacementGrants.Group.unavailable();
            try (var owner = service.orElseThrow()) {
                var kind = owner.call(format -> format.groupKind(work.attempt().group()));
                return new IcebergPlacementGrants.Group(kind, fixed.qualification().nativeSort(),
                        fixed.qualification().deleteAware());
            }
        });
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

    /** The installed format owner settles the original COMPACT operation, not a broader maintenance alias. */
    private boolean qualifiesOriginalCompact(WorkerCompactionRunHost.Target target) {
        return target.operation() == MaintenanceOperation.COMPACT && target.qualifiesCatalog(this::admits);
    }

    /** Narrow the existing deployment policy; its independent Worker resource grants remain required. */
    public WorkerCompactionRunHost.Policy policy(WorkerCompactionRunHost.Policy original) {
        return new QualifiedPolicy(requireNonNull(original));
    }

    private final class QualifiedPolicy implements WorkerCompactionRunHost.Policy {
        private final WorkerCompactionRunHost.Policy original;

        QualifiedPolicy(WorkerCompactionRunHost.Policy original) {
            this.original = original;
        }

        @Override public Optional<WorkerCompactionRunHost.SuccessorPublisher> successorPublisher(
                WorkerCompactionRunHost.Target target) {
            if (!ConnectorFormat.ICEBERG.formatName().equals(target.physical().format())) {
                return original.successorPublisher(target);
            }
            if (!qualifiesOriginalCompact(target)) return Optional.empty();
            return recovery.map(successor -> (request, claim, lease, checkpoint) -> {
                checkpoint.run();
                if (!target.qualifiesCatalog((catalog, tenant) -> request.catalog().equals(catalog)
                        && request.tenant().equals(tenant)) || !request.table().equals(target.physical())
                        || !request.run().tableId().equals(target.table().tableId())
                        || !request.run().versionBefore().equals(target.version())
                        || !request.run().runId().toString().equals(claim.executionId())
                        || !lease.leaseKey().equals("table-maintenance:" + request.run().tableId())
                        || lease.epoch() <= request.run().epoch() || lease.holderId().equals(request.run().holder())) {
                    throw new SecurityException("Iceberg recovery differs from its original run or successor");
                }
                var fixed = current(request.catalog(), request.tenant());
                fixed.qualification().metadata().requireWithin(request.budget());
                var sdk = artifact(fixed, request.tenant());
                var reopened = successor.reopen(request, claim, lease, checkpoint, sdk);
                checkpoint.run();
                if (!request.equals(reopened.input().request())
                        || !request.deployment().equals(reopened.input().original().admission().parent()
                                .plan().deployment())) {
                    throw new SecurityException("Iceberg recovery returned another original publication");
                }
                try {
                    return sdk.publish(reopened.authority(), reopened.input(), reopened.settlements(),
                            checkpoint).publication();
                } catch (java.io.IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
        }

        @Override public Optional<WorkerCompactionRunHost.Limits> qualify(WorkerCompactionRunHost.Target target) {
            if (ConnectorFormat.ICEBERG.formatName().equals(target.physical().format())
                    && !qualifiesOriginalCompact(target)) {
                return Optional.empty();
            }
            return original.qualify(target);
        }

        @Override public Optional<WorkerCompactionRunHost.RecordedPlanner> recordedPlanner(
                WorkerCompactionRunHost.Target target) {
            if (!ConnectorFormat.ICEBERG.formatName().equals(target.physical().format())) {
                return original.recordedPlanner(target);
            }
            if (!qualifiesOriginalCompact(target)) {
                return Optional.empty();
            }
            return Optional.of((request, checkpoint) -> {
                checkpoint.run();
                var fixed = current(request.catalog(), request.tenant());
                var artifact = artifact(fixed, request.tenant());
                var authority = owner.apply(fixed.declaration().deployment(), artifact);
                return artifact.recordedPlanner(fixed.declaration(), authority,
                        !fixed.qualification().deleteAware().isEmpty()).open(request, checkpoint);
            });
        }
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
                    budget.windowBytes(), budget.readStreams(), !fixed.qualification().deleteAware().isEmpty());
            return groups.open(source);
        });
    }

    private Map<String, String> resolved(CatalogDescriptor descriptor, String tenant) {
        return CompactionCatalogStorage.resolved(descriptor, tenant, plugins, secrets);
    }

    private IcebergCompactionFinalizationArtifact artifact(Current fixed, String tenant) {
        return new IcebergCompactionFinalizationArtifact(plugins, resolved(fixed.descriptor(), tenant),
                fixed.qualification().metadata());
    }
}
