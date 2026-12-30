package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.coordinator.query.statement.LanceFinalizationPeerEnrollments;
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
    public static final class Catalog {
        private final CatalogTenant scope;
        private final Map<String, String> originalOptions;
        private final Function<LanceCompactionPlanningArtifact, WorkerCompactionRunHost.RecordedPlanner> planner;

        /**
         * Binds the original planner to one qualified catalog deployment and tenant.
         * @param catalog built execution binding for the catalog revision
         * @param tenant tenant allowed by the deployment
         * @param declaration authoritative source declaration
         * @param authority source owner borrowed only by this planner
         * @param originalOptions resolved options, copied at binding time
         * @param profile original Native rewrite profile
         */
        public Catalog(CatalogExecutionBinding catalog, String tenant, SourceCatalogDeclaration declaration,
                ManagedSourceCatalog authority, Map<String, String> originalOptions,
                LanceOrdinaryRewriteGroup.Profile profile) {
            this(catalog, tenant, declaration, originalOptions,
                    artifact -> artifact.recordedPlanner(declaration, authority, profile));
            Objects.requireNonNull(authority);
            Objects.requireNonNull(profile);
        }

        Catalog(CatalogExecutionBinding catalog, String tenant, SourceCatalogDeclaration declaration,
                MetaLanceMaintenanceSource authority, Map<String, String> originalOptions,
                LanceOrdinaryRewriteGroup.Profile profile) {
            this(catalog, tenant, declaration, originalOptions,
                    artifact -> artifact.recordedPlanner(declaration, authority, profile));
            Objects.requireNonNull(authority);
            Objects.requireNonNull(profile);
        }

        private Catalog(CatalogExecutionBinding catalog, String tenant, SourceCatalogDeclaration declaration,
                Map<String, String> originalOptions,
                Function<LanceCompactionPlanningArtifact, WorkerCompactionRunHost.RecordedPlanner> factory) {
            Objects.requireNonNull(catalog);
            Objects.requireNonNull(declaration);
            this.originalOptions = Map.copyOf(originalOptions);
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
            scope = new CatalogTenant(catalog, tenant);
            planner = factory;
        }

        /** The resolved immutable options used by the planner constructor. */
        Map<String, String> originalOptions() { return originalOptions; }

        @Override public String toString() {
            return "LancePlanningCatalog[catalog=" + scope.catalog().getCatalogName() + ", revision="
                    + scope.catalog().getCatalogRevision() + "]";
        }
    }

    private record JournalControls(LanceRecordedPlanningDispatch dispatch, LanceQualifiedFinalization publisher) {}

    @FunctionalInterface
    private interface RecordedCompactionDispatchFactory {
        JournalControls bind(LanceRecordedPlanningClient remote, LanceFinalizationPeerEnrollments peers,
                PrivateTransport transport, String authorization, int maxActiveRuns);
    }

    /** Uses actual admitted owners and existing Coordinator runtime resources, not a configuration-created lease. */
    public static final class Runtime {
        private final ConnectorServiceAccess inventory;
        private final WorkerSelector placement;
        private final Supplier<List<WorkerInfo>> liveWorkers;
        private final LongSupplier controlEpoch;
        private final Function<CompactionPlanningRequest, ExecutionAnchor> originalOwner;
        private final LanceCompactionPlanningArtifact.GrantSource originalGrants;
        private final RecordedCompactionDispatchFactory recordedCompactionDispatchFactory;

        /**
         * Composes the planner and publisher from the existing Coordinator owners.
         * @param inventory installed connector service inventory
         * @param journal live execution journal borrowed by the planner and publisher
         * @param planning original planning window authority
         * @param tasks existing task dispatcher
         * @param placement scheduler for the admitted worker set
         * @param liveWorkers current registered workers
         * @param controlEpoch current Coordinator ownership epoch
         * @param originalOwner durable owner of each original planning run
         * @param originalGrants physical grants of the original publication
         */
        public Runtime(ConnectorServiceAccess inventory, QueryStateJournal journal,
                LanceRecordedPlanningDispatch.Journal planning, TaskDispatcher tasks,
                WorkerSelector placement, Supplier<List<WorkerInfo>> liveWorkers, LongSupplier controlEpoch,
                Function<CompactionPlanningRequest, ExecutionAnchor> originalOwner,
                LanceCompactionPlanningArtifact.GrantSource originalGrants) {
            this.inventory = Objects.requireNonNull(inventory);
            this.placement = Objects.requireNonNull(placement);
            this.liveWorkers = Objects.requireNonNull(liveWorkers);
            this.controlEpoch = Objects.requireNonNull(controlEpoch);
            this.originalOwner = Objects.requireNonNull(originalOwner);
            this.originalGrants = Objects.requireNonNull(originalGrants);
            Objects.requireNonNull(journal);
            Objects.requireNonNull(tasks);
            // Provide the two operations that borrow the journal; never hand its lifecycle to a caller.
            this.recordedCompactionDispatchFactory = (remote, peers, transport, authorization, maxActiveRuns) ->
                    new JournalControls(
                            new LanceRecordedPlanningDispatch(planning, tasks, remote, transport.exitWait()),
                            new LanceQualifiedFinalization(peers, transport.mutualTlsClient(), authorization,
                                    transport.clock(), journal, tasks, transport.exitWait(), maxActiveRuns));
        }
    }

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
            Function<org.pangrova.metadata.api.catalog.CatalogDescriptor, MetaLanceMaintenanceSource> owner) {}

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
        var budget = stages.limits().budget();
        if (evidence.indexed() && (finalization.indexedProducerSpillBytes() == 0
                || finalization.indexedProducerSpillBytes() > budget.maxOutputBytesPerGroup())) {
            throw new IllegalArgumentException(
                    "Signed BTree compaction requires an explicit indexed producer spill grant within group output");
        }
        if (finalization.memoryBytes() > budget.maxWorkingSetBytesPerGroup()) {
            throw new IllegalArgumentException("Lance finalization exceeds the configured group working set");
        }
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
        var planning = evidence.planning();
        var finalization = evidence.finalization();
        var provider = LanceCoordinatorRoleEvidence.provider(planning, finalization);
        var planner = planning.workers().get(0).verified();
        var publisher = finalization.workers().get(0).verified();
        if (!planner.acceptance().release().equals(publisher.acceptance().release())
                || !planner.observedArtifacts().equals(publisher.observedArtifacts())
                || base.lancePlanning().isPresent() || catalogs.isEmpty()) {
            throw new IllegalArgumentException("Lance compaction requires separate roles of one installed release");
        }
        var runs = new LanceRecordedPlanningRuns(base.maxActiveRuns());
        var registered = new LanceRecordedPlannerSelection(runtime.placement, planning.bind(runtime.liveWorkers),
                runtime.originalOwner, runtime.controlEpoch);
        var authorization = transport.serviceAuthorization().get();
        var remote = new LanceRecordedPlanningClient(transport.mutualTlsClient(), authorization, transport.clock());
        var controls = runtime.recordedCompactionDispatchFactory.bind(remote, finalization.bind(runtime.liveWorkers),
                transport, authorization, base.maxActiveRuns());
        var publish = controls.publisher();
        var recorded = LanceCompactionPlanningArtifact.registeredWorker(controls.dispatch(), registered);
        var scopes = new HashMap<CatalogTenant, WorkerCompactionRunHost.RecordedPlanner>();
        for (var catalog : catalogs) {
            if (!isQualifiedStorage(catalog.originalOptions().get("warehouse"), provider)) {
                throw new IllegalArgumentException("Lance maintenance catalog differs from its signed provider");
            }
            var artifact = new LanceCompactionPlanningArtifact(runtime.inventory, catalog.originalOptions(), publish,
                    recorded, request -> {
                        var grants = runtime.originalGrants.original(request);
                        if (!runtime.originalOwner.apply(request).equals(grants.owner())) {
                            throw new IllegalStateException("Lance publisher no longer owns the original planning run");
                        }
                        return grants;
                    }, runs, evidence);
            var original = catalog.planner.apply(artifact);
            if (scopes.putIfAbsent(catalog.scope, original) != null) {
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
        return CompactionStageControlTransport.startMutualTls(transport.listener(), transport.authenticateWorkers(),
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
