package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.coordinator.query.statement.LanceQualifiedFinalization;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningClient;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningDispatch;
import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector.QualifiedGrantPolicy;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.table.api.enums.MaintenanceOperation;

import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Explicit composition for a deployment that already holds independent same-version Lance Worker evidence. */
@Internal
public final class LanceRecordedCompactionDeployment {
    private LanceRecordedCompactionDeployment() {}

    record CatalogTenant(CatalogExecutionBinding catalog, String tenant) {}

    /** Exact existing catalog deployment, trusted resolved options and original Native SDK profile. */
    public record Catalog(CatalogExecutionBinding catalog, String tenant, SourceCatalogDeclaration declaration,
            ManagedSourceCatalog authority, Map<String, String> originalOptions,
            LanceOrdinaryRewriteGroup.Profile profile) {
        public Catalog {
            Objects.requireNonNull(catalog);
            Objects.requireNonNull(declaration);
            Objects.requireNonNull(authority);
            Objects.requireNonNull(profile);
            originalOptions = Map.copyOf(originalOptions);
            var id = declaration.deployment();
            if (tenant == null || tenant.isBlank() || !ConnectorFormat.LANCE.connectorId()
                    .equals(declaration.provider())
                    || !declaration.provider().equals(catalog.getConnectorProvider())
                    || !id.catalog().equals(catalog.getCatalogName())
                    || !id.incarnation().equals(catalog.getCatalogIncarnationId())
                    || id.revision() != catalog.getCatalogRevision()
                    || !CatalogDeploymentFingerprint.checksum(declaration).equals(catalog.getConfigurationFingerprint())
                    || (!declaration.allowedTenants().isEmpty() && !declaration.allowedTenants().contains(tenant))) {
                throw new IllegalArgumentException("Lance planner requires one exact qualified deployment and tenant");
            }
        }

        @Override public String toString() {
            return "LancePlanningCatalog[catalog=" + catalog.getCatalogName() + ", revision="
                    + catalog.getCatalogRevision() + "]";
        }
    }

    /** Uses actual admitted owners and existing Coordinator runtime resources, not a configuration-created lease. */
    public record Runtime(ConnectorServiceAccess inventory, QueryStateJournal journal, TaskDispatcher tasks,
            WorkerSelector placement, Supplier<List<WorkerInfo>> liveWorkers, LongSupplier controlEpoch,
            Function<CompactionPlanningRequest, ExecutionAnchor> originalOwner,
            LanceCompactionPlanningArtifact.GrantSource originalGrants) {}

    /** Existing private client transport and explicit listener policy. */
    public record PrivateTransport(HttpClient mutualTlsClient, Supplier<String> serviceAuthorization, Clock clock,
            Duration exitWait, CompactionStageControlTransport.Settings listener,
            CompactionStageControlTransport.PeerAuthenticator authenticateWorkers,
            Function<CoordinatorStageServices, List<CompactionStageControlTransport.Endpoint<?>>> existingRoutes) {}

    /** Separate finite limits and original Worker resource policy; no inheritance from another format. */
    public record StageAdmission(WorkerCompactionRunHost.Limits limits, QualifiedGrantPolicy grants) {
        public StageAdmission {
            Objects.requireNonNull(limits);
            Objects.requireNonNull(grants);
        }
    }

    record HostedCatalogs(org.pangrova.metadata.catalog.registry.CatalogRegistry catalog,
            org.pangrova.coordinator.metadata.PluginConnectorHandleFactory plugins,
            org.pangrova.security.api.secret.SecretResolver secrets,
            Function<org.pangrova.metadata.api.catalog.CatalogDescriptor, Optional<ManagedSourceCatalog>> owner) {}

    private record ResolvedCatalogs(List<Catalog> scopes, ConnectorServiceAccess inventory) {
        private ResolvedCatalogs {
            scopes = List.copyOf(scopes);
            Objects.requireNonNull(inventory);
            if (scopes.isEmpty()) {
                throw new IllegalArgumentException("Lance compaction needs an explicitly qualified catalog");
            }
        }
    }

    /** Prepared before startup; runtime resources are resolved only from the initialized query owner. */
    public static final class Startup {
        private final LanceCoordinatorRoleEvidence evidence;
        private final Function<HostedCatalogs, ResolvedCatalogs> catalogSource;
        private final Function<QueryBootstrap, LanceCompactionPlanningArtifact.GrantSource> grants;
        private final PrivateTransport transport;
        private final StageAdmission stages;

        private Startup(LanceCoordinatorRoleEvidence evidence, Function<HostedCatalogs, ResolvedCatalogs> catalogSource,
                Function<QueryBootstrap, LanceCompactionPlanningArtifact.GrantSource> grants,
                PrivateTransport transport, StageAdmission stages) {
            this.evidence = Objects.requireNonNull(evidence);
            this.catalogSource = Objects.requireNonNull(catalogSource);
            this.grants = Objects.requireNonNull(grants);
            this.transport = Objects.requireNonNull(transport);
            this.stages = Objects.requireNonNull(stages);
        }

        CoordinatorCompactionDeployment activate(CoordinatorCompactionDeployment base, QueryBootstrap query,
                HostedCatalogs hosted) {
            var catalogs = catalogSource.apply(hosted);
            var runtime = query.lanceCompactionRuntime(catalogs.inventory(), grants.apply(query));
            return compose(base, evidence, catalogs.scopes(), runtime, transport, stages);
        }
    }

    /** Offline peer provisioning is separate from the live registered-Worker view. */
    public record EnrolledPeer(org.pangrova.server.bootstrap.enums.TrustedReleaseRole role,
            org.pangrova.coordinator.query.statement.LanceCompactionPeerIdentity worker, String tlsLeafSha256) {}

    /** Verifies the independent release roles against the artifact actually running this Coordinator. */
    public static Startup verifiedStartup(java.nio.file.Path key, java.nio.file.Path manifest,
            List<EnrolledPeer> peers, List<Catalog> catalogs, ConnectorServiceAccess inventory,
            LanceCompactionPlanningArtifact.GrantSource grants, PrivateTransport transport, StageAdmission stages)
            throws java.io.IOException, java.security.GeneralSecurityException, java.net.URISyntaxException {
        var resolved = new ResolvedCatalogs(catalogs, inventory);
        Objects.requireNonNull(grants);
        return new Startup(verify(key, manifest, peers), ignored -> resolved, ignored -> grants, transport, stages);
    }

    private static LanceCoordinatorRoleEvidence verify(java.nio.file.Path key, java.nio.file.Path manifest,
            List<EnrolledPeer> peers)
            throws java.io.IOException, java.security.GeneralSecurityException, java.net.URISyntaxException {
        var installed = org.pangrova.server.bootstrap.VerifiedRoleDeployment.runningArtifact(
                PangrovaCoordinatorMain.class);
        return LanceCoordinatorRoleEvidence.load(key, manifest, installed,
                LanceCoordinatorRoleEvidence.boundedPeers(peers).stream()
                        .map(peer -> new LanceCoordinatorRoleEvidence.Peer(peer.role(), peer.worker(),
                                peer.tlsLeafSha256()))
                        .toList());
    }

    static Startup verifiedHostedStartup(java.nio.file.Path key, java.nio.file.Path releaseManifest,
            List<EnrolledPeer> enrollments, List<LanceCompactionCatalogs.Scope> catalogs,
            LanceCompactionFinalizationBudget finalization, PrivateTransport transport, StageAdmission stages)
            throws java.io.IOException, java.security.GeneralSecurityException, java.net.URISyntaxException {
        var scopes = List.copyOf(catalogs);
        if (scopes.isEmpty() || scopes.size() > 64) {
            throw new IllegalArgumentException("Lance compaction needs bounded, explicitly qualified catalogs");
        }
        var evidence = verify(key, releaseManifest, enrollments);
        Objects.requireNonNull(finalization);
        return new Startup(evidence, hosted -> new ResolvedCatalogs(scopes.stream()
                .map(scope -> LanceCompactionCatalogs.resolve(scope, hosted.catalog()::getCatalogDescriptor,
                        hosted.plugins(), hosted.secrets(), hosted.owner()))
                .toList(), hosted.plugins()), query -> query.originalLanceFinalizationGrants(finalization),
                transport, stages);
    }

    /** Prepares a named provider from explicit local enrollment and separate signed release evidence. */
    public static Startup verifiedStartupFromFiles(java.nio.file.Path key, java.nio.file.Path releaseManifest,
            java.nio.file.Path enrollments, List<Catalog> catalogs, ConnectorServiceAccess inventory,
            LanceCompactionPlanningArtifact.GrantSource grants, PrivateTransport transport, StageAdmission stages)
            throws java.io.IOException, java.security.GeneralSecurityException, java.net.URISyntaxException {
        return verifiedStartup(key, releaseManifest, LanceCompactionEnrollmentManifest.read(enrollments),
                catalogs, inventory, grants, transport, stages);
    }

    static CoordinatorCompactionDeployment compose(CoordinatorCompactionDeployment base,
            LanceCoordinatorRoleEvidence evidence, List<Catalog> catalogs, Runtime runtime,
            PrivateTransport transport, StageAdmission stages) {
        return compose(base, evidence.planning(), evidence.finalization(), catalogs, runtime, transport, stages);
    }

    /** Contributes the exact Lance planning policy and reverse role to the existing deployment coordinator. */
    public static CoordinatorCompactionDeployment compose(CoordinatorCompactionDeployment base,
            TrustedLanceRecordedPlanningCoordinatorRelease planning,
            TrustedLanceFinalizationCoordinatorRelease finalization, List<Catalog> catalogs,
            Runtime runtime, PrivateTransport transport, StageAdmission stages) {
        var provider = LanceCoordinatorRoleEvidence.provider(planning, finalization);
        var planner = planning.workers().get(0).verified();
        var publisher = finalization.workers().get(0).verified();
        if (!planner.acceptance().release().equals(publisher.acceptance().release())
                || !planner.observedArtifacts().equals(publisher.observedArtifacts())
                || base.lancePlanning().isPresent() || catalogs.isEmpty()) {
            throw new IllegalArgumentException("Lance compaction requires separate roles of one installed release");
        }
        var runs = new LanceRecordedPlanningRuns(base.maxActiveRuns());
        var registered = new LanceRecordedPlannerSelection(runtime.placement(), planning.bind(runtime.liveWorkers()),
                runtime.originalOwner(), runtime.controlEpoch());
        var authorization = transport.serviceAuthorization().get();
        var remote = new LanceRecordedPlanningClient(transport.mutualTlsClient(), authorization, transport.clock());
        var dispatch = new LanceRecordedPlanningDispatch(runtime.journal(), runtime.tasks(), remote,
                transport.exitWait());
        var publish = new LanceQualifiedFinalization(finalization.bind(runtime.liveWorkers()),
                transport.mutualTlsClient(), authorization, transport.clock(), runtime.journal(),
                runtime.tasks(), transport.exitWait(), base.maxActiveRuns());
        var recorded = LanceCompactionPlanningArtifact.registeredWorker(dispatch, registered);
        var scopes = new HashMap<CatalogTenant, WorkerCompactionRunHost.RecordedPlanner>();
        for (var catalog : catalogs) {
            if (!isQualifiedStorage(catalog.originalOptions().get("warehouse"), provider)) {
                throw new IllegalArgumentException("Lance maintenance catalog differs from its signed provider");
            }
            var artifact = new LanceCompactionPlanningArtifact(runtime.inventory(), catalog.originalOptions(), publish,
                    recorded, request -> {
                        var grants = runtime.originalGrants().original(request);
                        if (!runtime.originalOwner().apply(request).equals(grants.owner())) {
                            throw new IllegalStateException("Lance publisher no longer owns the original planning run");
                        }
                        return grants;
                    }, runs);
            var original = artifact.recordedPlanner(catalog.declaration(), catalog.authority(), catalog.profile());
            if (scopes.putIfAbsent(new CatalogTenant(catalog.catalog(), catalog.tenant()), original) != null) {
                throw new IllegalArgumentException("Duplicate exact Lance planning catalog");
            }
        }
        var deploymentPolicy = policy(base.policy(), Map.copyOf(scopes), stages.limits(), provider);
        var deploymentGrants = qualifiedStageGrants(base.grants(), stages, Set.copyOf(scopes.keySet()), provider);
        return new CoordinatorCompactionDeployment(deploymentPolicy, deploymentGrants, base.maxActiveRuns(),
                base.leaseTtl(), roles -> start(transport, roles, publish),
                base.preparedRecovery(),
                base.ordinaryIceberg(), base.paimonMow(), Optional.of(runs));
    }

    private static CompactionStageControlTransport start(PrivateTransport transport, CoordinatorStageServices roles,
            LanceQualifiedFinalization publish) {
        var routes = new ArrayList<>(transport.existingRoutes().apply(roles));
        routes.add(roles.lanceRecordedPlanningEndpoint());
        routes.add(roles.lanceOrdinaryEndpoint());
        routes.add(LanceFinalizationTaskEndpoint.bind(publish::readOriginalTask));
        routes.add(LanceFinalizationTaskEndpoint.bindCatalog(publish::readOriginalCatalog));
        routes.add(LanceFinalizationTaskEndpoint.bindSettlement(publish::readOriginalSettlement));
        routes.add(LanceFinalizationTaskEndpoint.bindObjects(publish::originalFinalObjects));
        routes.add(LanceFinalizationTaskEndpoint.bindSource(publish::readOriginalSource));
        return CompactionStageControlTransport.start(transport.listener(), transport.authenticateWorkers(),
                roles.withFrozenStageRead(routes));
    }

    private static WorkerCompactionRunHost.Policy policy(WorkerCompactionRunHost.Policy base,
            Map<CatalogTenant, WorkerCompactionRunHost.RecordedPlanner> scopes, WorkerCompactionRunHost.Limits limits,
            StorageType provider) {
        return new WorkerCompactionRunHost.Policy() {
            @Override public Optional<WorkerCompactionRunHost.Limits> qualify(WorkerCompactionRunHost.Target target) {
                return isLance(target) ? recordedPlanner(target).map(ignored -> limits) : base.qualify(target);
            }

            @Override public Optional<WorkerCompactionRunHost.RecordedPlanner> recordedPlanner(
                    WorkerCompactionRunHost.Target target) {
                if (!isLance(target)) return base.recordedPlanner(target);
                if (target.operation() != MaintenanceOperation.COMPACT
                        || !isQualifiedStorage(target.physical().location(), provider)
                        || !target.qualifiesCatalog((catalog, tenant) ->
                                scopes.containsKey(new CatalogTenant(catalog, tenant)))) {
                    return Optional.empty();
                }
                return Optional.of((request, current) -> {
                    current.run();
                    var original = scopes.get(new CatalogTenant(request.catalog(), request.tenant()));
                    if (original == null) throw new IllegalStateException("Lance planning catalog scope changed");
                    return original.open(request, current);
                });
            }
        };
    }

    static QualifiedGrantPolicy qualifiedStageGrants(QualifiedGrantPolicy original, StageAdmission stages,
            Set<CatalogTenant> scopes) {
        return qualifiedStageGrants(original, stages, scopes, StorageType.S3);
    }

    static QualifiedGrantPolicy qualifiedStageGrants(QualifiedGrantPolicy original, StageAdmission stages,
            Set<CatalogTenant> scopes, StorageType provider) {
        return new QualifiedGrantPolicy() {
            @Override public Optional<StageResourceGrant> grant(
                    WorkerInfo worker, SecurityContext security, CompactionStageCodec.Work work) {
                return select(security, work).flatMap(policy -> policy.grant(worker, security, work));
            }

            @Override public Function<WorkerInfo, Optional<StageResourceGrant>> forPlacement(
                    SecurityContext security, CompactionStageCodec.Work work) {
                return select(security, work).map(policy -> policy.forPlacement(security, work))
                        .orElseGet(() -> ignored -> Optional.empty());
            }

            private Optional<QualifiedGrantPolicy> select(SecurityContext security, CompactionStageCodec.Work work) {
                var table = work.attempt().plan().table();
                boolean lanceProvider = ConnectorFormat.LANCE.connectorId()
                        .equals(work.catalog().getConnectorProvider());
                boolean lanceTable = ConnectorFormat.LANCE.formatName().equals(table.format());
                if (!lanceProvider && !lanceTable) return Optional.of(original);
                return lanceProvider && lanceTable && isQualifiedStorage(table.location(), provider)
                        && scopes.contains(new CatalogTenant(work.catalog(), security.getTenantId()))
                        && stages.limits().budget().equals(work.attempt().plan().budget())
                        ? Optional.of(stages.grants()) : Optional.empty();
            }
        };
    }

    private static boolean isQualifiedStorage(String location, StorageType provider) {
        try {
            return StorageObjectScope.requireRemoteProvider(location) == provider;
        } catch (IllegalArgumentException unsupported) {
            return false;
        }
    }

    private static boolean isLance(WorkerCompactionRunHost.Target target) {
        return ConnectorFormat.LANCE.formatName().equals(target.physical().format());
    }
}
