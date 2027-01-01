package org.pangrova.coordinator.query.execution.dispatch.dag;

import com.google.protobuf.ByteString;

import java.util.Objects;
import java.util.Optional;
import java.util.function.BiPredicate;
import java.util.function.Function;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.catalog.OriginalRetainedFile;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec.OriginalEquality;
import org.pangrova.query.api.session.QuerySession;

/**
 * Late-bound authority for Native exact read-receipt planning. The coordinator
 * process wires its Native control bootstrap after the query dispatcher is
 * already built, so the resolver is bound afterwards and read per stage.
 */
public final class NativeReadReceiptPorts {
    private volatile Function<CatalogDescriptor, Optional<NativeDatasetReadReceiptPort>> resolver;
    private final NativeWritePlacement writePlacement = new NativeWritePlacement();
    private volatile Function<String, CatalogDescriptor> extentCatalogLookup;

    private record FileCopy(Function<String, ExecutionAnchor> executions,
            Function<SourceCatalogDeployment, StageFileSnapshotAuthority> catalogs) {}

    private volatile FileCopy fileCopy;

    /** Only the original separately qualified FILE reader can host an APPEND with a retained source. */
    public void bindRetainedFileWriter(
            org.pangrova.coordinator.file.importing.RetainedStageFileIssuer.Installed installed,
            Function<String, ExecutionAnchor> executions,
            Function<SourceCatalogDeployment, StageFileSnapshotAuthority> catalogs) {
        var access = new FileCopy(Objects.requireNonNull(executions), Objects.requireNonNull(catalogs));
        writePlacement.installRetainedFile(installed);
        fileCopy = access;
    }

    /** Invoked after both the protected write and the exact source field read have been authorized. */
    public OriginalRetainedFile pinManagedFile(QuerySession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, String field, java.util.UUID publication,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog, String destination) {
        var access = fileCopy;
        if (access == null || !session.tenantId().equals(key.tenant())) {
            throw new IllegalStateException("Managed FILE copy requires an independently qualified FILE reader");
        }
        var owner = access.executions().apply(session.queryId());
        if (!session.queryId().equals(owner.executionId())) {
            throw new IllegalStateException("Managed FILE requires its original write owner");
        }
        var source = new StageFileSnapshotAuthority.Publication(key, snapshot, owner, field, publication,
                catalog, destination);
        return access.catalogs().apply(snapshot.deployment()).pinRetainedStageFile(source);
    }

    private volatile org.pangrova.protocol.catalog.LanceOssStableMutationQualification mutation;
    private volatile org.pangrova.protocol.catalog.LanceOssSelectedReadQualification selectedReader;

    boolean supportsOssMutationTarget(org.pangrova.protocol.v2.DataSplit split, String tenant, WorkerInfo worker) {
        var source = org.pangrova.protocol.source.SourceSnapshotCodec.decode(
                split.getFileDetail().getScanPartition().getAcceptedSnapshot(), split.getCatalog());
        var writer = mutation;
        var reader = selectedReader;
        return writer != null && reader != null && source.tenant().equals(tenant)
                && worker.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                && writer.supportsTarget(source, split.getCatalog(), worker.workerId(),
                        worker.workerExecutionIdentity(), worker.capabilityInventory())
                && reader.supports(source, split.getCatalog(), worker.workerExecutionIdentity(),
                        worker.capabilityInventory());
    }

    void bindExtentCatalogLookup(Function<String, CatalogDescriptor> catalogs) {
        extentCatalogLookup = Objects.requireNonNull(catalogs);
    }

    boolean supportsExtentRead(org.pangrova.protocol.v2.DataSplit split, String tenant, WorkerInfo worker) {
        var source = org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.requireSelected(
                split.getFileDetail().getScanPartition()).snapshot();
        if (!source.tenant().equals(tenant)
                || worker.healthState() != org.pangrova.scheduler.api.enums.HealthState.ACTIVE
                || worker.workerExecutionIdentity() == null || worker.capabilityInventory() == null) return false;
        var identity = worker.workerExecutionIdentity();
        var target = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                worker.workerId(), identity.admissionDomainId(), identity.incarnationId(),
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()));
        var catalogs = extentCatalogLookup;
        return catalogs != null && forCatalog(catalogs.apply(source.deployment().catalog()))
                .filter(port -> port.supportsOriginalExtentPartitionWorker(split, target)).isPresent();
    }

    /** Binds only operation-specific signed OSS row mutations to their terminal writer. */
    public void bindPrivateOssStableMutation(
            org.pangrova.protocol.catalog.LanceOssStableMutationQualification qualification,
            org.pangrova.protocol.catalog.LanceOssSelectedReadQualification reader) {
        selectedReader = Objects.requireNonNull(reader);
        writePlacement.installOssStableMutation(qualification);
        mutation = qualification;
    }

    /** Installs a separate write route without exposing its mutable lifecycle owner. */
    public void bindPrivateOssOverwrite(org.pangrova.protocol.catalog.LanceOssOverwriteQualification qualification) {
        writePlacement.installOssOverwrite(qualification);
    }

    Optional<java.util.function.Predicate<WorkerInfo>> originalWritePlacement(
            org.pangrova.protocol.rest.config.WriteConfig config, String tenant,
            java.util.List<org.pangrova.protocol.v2.OperatorBinding> operators) {
        return writePlacement.forTask(config, tenant, operators);
    }

    /** Exact Native index placement evaluated against this task's immutable bindings and live Worker. */
    public interface NativeIndexPlacement {
        long admittedReadBytes(String tenant, org.pangrova.protocol.v2.OperatorBinding binding);
        boolean supports(String tenant, java.util.List<org.pangrova.protocol.v2.OperatorBinding> bindings,
                WorkerInfo worker);
    }

    private volatile NativeIndexPlacement nativeIndexRead;
    private final org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement generatedReads =
            new org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement();

    /** Same ordinary placement port, independently signed generated overlay readers only. */
    public void bindPrivateGeneratedValuesRead(
            org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment enrollment) {
        generatedReads.install(enrollment);
    }

    boolean supportsGeneratedValuesRead(String tenant,
            java.util.List<org.pangrova.protocol.v2.OperatorBinding> bindings, WorkerInfo worker) {
        return generatedReads.matches(tenant, bindings, worker);
    }

    public synchronized void bindPrivateNativeIndexRead(NativeIndexPlacement placement) {
        if (nativeIndexRead != null) throw new IllegalStateException("Native index read placement already installed");
        nativeIndexRead = Objects.requireNonNull(placement);
    }

    boolean supportsNativeIndexRead(String tenant, java.util.List<org.pangrova.protocol.v2.OperatorBinding> bindings,
            WorkerInfo worker) {
        var installed = nativeIndexRead;
        return installed != null && installed.supports(tenant, bindings, worker);
    }

    org.pangrova.protocol.execution.BoundExecutionPlan bindNativeIndexResources(String tenant,
            org.pangrova.protocol.execution.BoundExecutionPlan plan) {
        var original = plan.operatorBindings();
        if (original.stream().flatMap(binding -> binding.getArtifactsList().stream())
                .noneMatch(org.pangrova.protocol.v2.ArtifactBinding::hasOriginalIndexStorage)) return plan;
        var installed = nativeIndexRead;
        if (installed == null) throw new IllegalStateException("Exact Native index read placement is not configured");
        var bound = new java.util.ArrayList<org.pangrova.protocol.v2.OperatorBinding>(original.size());
        for (var operator : original) {
            boolean index = operator.getArtifactsList().stream()
                    .anyMatch(org.pangrova.protocol.v2.ArtifactBinding::hasOriginalIndexStorage);
            if (!index) {
                bound.add(operator);
                continue;
            }
            long bytes = installed.admittedReadBytes(tenant, operator);
            long supplied = operator.getResources().getObjectStoreReadBytes();
            if (bytes <= 0 || (supplied != 0 && supplied != bytes)
                    || operator.getResources().getObjectStoreWriteBytes() != 0) {
                throw new IllegalArgumentException(
                        "Exact Native index read resource differs from its qualified budget");
            }
            bound.add(operator.toBuilder().setResources(operator.getResources().toBuilder()
                    .setObjectStoreReadBytes(bytes)).build());
        }
        return new org.pangrova.protocol.execution.BoundExecutionPlan(
                plan.planBytes(), bound, plan.resultColumnTypes());
    }

    private volatile ScalarQualificationResolver scalarQualification;
    private volatile OfficialQualificationResolver officialQualification;
    private volatile BiPredicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource,
            org.pangrova.coordinator.worker.WorkerInfo> paimonOssLogicalRead;

    /** Independent release placement over the registered Worker inventory, not a new read permission. */
    public synchronized void bindPrivatePaimonOssLogicalRead(
            BiPredicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource,
                    org.pangrova.coordinator.worker.WorkerInfo> placement) {
        if (paimonOssLogicalRead != null) {
            throw new IllegalStateException("Original Paimon OSS logical placement is already installed");
        }
        paimonOssLogicalRead = Objects.requireNonNull(placement);
    }

    boolean supportsPaimonOssLogicalRead(org.pangrova.protocol.catalog.PaimonOssLogicalReadSource source,
            org.pangrova.coordinator.worker.WorkerInfo worker) {
        var installed = paimonOssLogicalRead;
        return installed != null && installed.test(source, worker);
    }

    @FunctionalInterface
    public interface IcebergEqualityPlacement {
        boolean supports(org.pangrova.protocol.v2.DataSplit split, String tenant, WorkerInfo worker);
    }

    private volatile org.pangrova.protocol.catalog.ExternalLanceReadQualification externalLanceRead;

    /** The private read cohort identifies a single Worker incarnation and signed Native inventory. */
    public synchronized void bindExternalLanceRead(org.pangrova.protocol.catalog.ExternalLanceReadQualification role) {
        if (externalLanceRead != null) throw new IllegalStateException("External Lance placement already bound");
        externalLanceRead = Objects.requireNonNull(role);
    }

    boolean supportsExternalLanceRead(String tenant, WorkerInfo worker) {
        var role = externalLanceRead;
        return role != null && role.inventory().registration().key().tenant().equals(tenant)
                && role.worker().equals(worker.workerExecutionIdentity())
                && role.inventoryMatches(worker.capabilityInventory());
    }

    private volatile org.pangrova.protocol.catalog.ExternalPaimonReadQualification externalPaimonRead;

    /** The private read cohort identifies a single Worker incarnation and signed Native inventory. */
    public synchronized void bindExternalPaimonRead(
            org.pangrova.protocol.catalog.ExternalPaimonReadQualification role) {
        if (externalPaimonRead != null) throw new IllegalStateException("External Paimon placement already bound");
        externalPaimonRead = Objects.requireNonNull(role);
    }

    boolean supportsExternalPaimonRead(String tenant, WorkerInfo worker) {
        var role = externalPaimonRead;
        return role != null && role.selected().inventory().key().tenant().equals(tenant)
                && role.worker().equals(worker.workerExecutionIdentity())
                && role.inventoryMatches(worker.capabilityInventory());
    }

    private volatile IcebergEqualityPlacement icebergEqualityRead;

    /** Only an independent same-version acceptance can enroll the original retained candidate placement. */
    public synchronized void bindPrivateIcebergEqualityRead(IcebergEqualityPlacement placement) {
        if (icebergEqualityRead != null) {
            throw new IllegalStateException("Iceberg equality placement is already installed");
        }
        icebergEqualityRead = Objects.requireNonNull(placement);
    }

    boolean supportsIcebergEqualityRead(org.pangrova.protocol.v2.DataSplit split, String tenant, WorkerInfo worker) {
        var role = icebergEqualityRead;
        return role != null && role.supports(split, tenant, worker);
    }

    private volatile BiPredicate<PaimonAcceptedSnapshotPlacementSource, WorkerInfo> paimonSnapshotHistory;

    /** Bound only by independent verified deployment owners; ordinary reads do not install this role. */
    public synchronized void bindPrivatePaimonSnapshotHistory(
            BiPredicate<PaimonAcceptedSnapshotPlacementSource, WorkerInfo> placement) {
        if (paimonSnapshotHistory != null) {
            throw new IllegalStateException("Paimon snapshot history placement is already installed");
        }
        paimonSnapshotHistory = Objects.requireNonNull(placement);
    }

    boolean supportsPaimonSnapshotHistory(PaimonAcceptedSnapshotPlacementSource source, WorkerInfo worker) {
        var installed = paimonSnapshotHistory;
        return installed != null && installed.test(source, worker);
    }

    /** Bound to the same admitted query, Worker and source as the selection. */
    @FunctionalInterface
    public interface ScalarPlanner {
        Optional<org.pangrova.protocol.v2.DataSplit> plan(org.pangrova.connector.api.session.ConnectorSession session,
                NativeDatasetReadReceiptPort.ScalarReadRequest request);
    }

    /** Actual private host proof, not a credential or a new retained snapshot lease. */
    public record ScalarQualification(ConnectorQueryAuthority owner, SourceRetentionIdentity publication,
            SnapshotPinOwner originalPin, int fieldId, NativeDatasetReadReceiptPort.ScalarReadTarget worker,
            String residualSha256Hex, Optional<ScalarPlanner> planner) {
        public ScalarQualification(ConnectorQueryAuthority owner, SourceRetentionIdentity publication,
                SnapshotPinOwner originalPin, int fieldId, NativeDatasetReadReceiptPort.ScalarReadTarget worker,
                String residualSha256Hex) {
            this(owner, publication, originalPin, fieldId, worker, residualSha256Hex, Optional.empty());
        }

        public ScalarQualification(ConnectorQueryAuthority owner, SourceRetentionIdentity publication,
                SnapshotPinOwner originalPin, int fieldId, NativeDatasetReadReceiptPort.ScalarReadTarget worker) {
            this(owner, publication, originalPin, fieldId, worker, "");
        }

        public ScalarQualification(ConnectorQueryAuthority owner, SourceRetentionIdentity publication,
                SnapshotPinOwner originalPin, int fieldId, NativeDatasetReadReceiptPort.ScalarReadTarget worker,
                ByteString residualSha256) {
            this(owner, publication, originalPin, fieldId, worker,
                    java.util.HexFormat.of().formatHex(Objects.requireNonNull(residualSha256).toByteArray()));
        }

        public ScalarQualification {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(publication);
            Objects.requireNonNull(originalPin);
            Objects.requireNonNull(worker);
            Objects.requireNonNull(residualSha256Hex);
            if (planner.isPresent() && worker.profile() != org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.OSS_SINGLE) {
                throw new IllegalArgumentException("Query-bound planning requires the original OSS B-tree role");
            }
            int coverageBytes = worker.profile() == org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile
                    .EXACT_TWO_RESIDUAL ? 32 : 0;
            if (fieldId < 0 || residualSha256Hex.length() != 2 * coverageBytes
                    || !residualSha256Hex.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f')) {
                throw new IllegalArgumentException("Scalar read lacks its original observed field and coverage");
            }
        }

        public ByteString residualSha256() {
            return ByteString.copyFrom(java.util.HexFormat.of().parseHex(residualSha256Hex));
        }
    }

    @FunctionalInterface
    public interface ScalarQualificationResolver {
        Optional<ScalarQualification> resolve(QuerySession query, SourceTableKey key, AcceptedSourceSnapshot snapshot,
                OriginalEquality predicate);
    }

    /** Only a separately qualified host can bind a retained scalar reader. */
    public synchronized void bindPrivateScalarQualification(ScalarQualificationResolver authority) {
        if (scalarQualification != null) throw new IllegalStateException("Scalar qualification already installed");
        scalarQualification = Objects.requireNonNull(authority);
    }

    boolean hasScalarQualification() { return scalarQualification != null; }

    Optional<ScalarQualification> scalarQualification(QuerySession query, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, OriginalEquality equality) {
        var current = scalarQualification;
        if (current == null || query.queryAuthority().isEmpty()) return Optional.empty();
        var result = current.resolve(query, key, snapshot, equality);
        return result.filter(proof -> proof.worker().profile().accepts(snapshot.datasetUri())
                && proof.owner() == query.queryAuthority().orElseThrow()
                && !proof.owner().isClosed() && proof.publication().equals(SourceRetentionIdentity.from(snapshot)));
    }

    public record OfficialQualification(ConnectorQueryAuthority owner, SourceRetentionIdentity publication,
            SnapshotPinOwner originalPin, NativeDatasetReadReceiptPort.OfficialReadTarget worker) {
        public OfficialQualification {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(publication);
            Objects.requireNonNull(originalPin);
            Objects.requireNonNull(worker);
        }
    }

    @FunctionalInterface
    public interface OfficialQualificationResolver {
        Optional<OfficialQualification> resolve(QuerySession query, SourceTableKey key, AcceptedSourceSnapshot snapshot,
                org.pangrova.protocol.v2.LanceOfficialIndexReadIntent intent);
    }

    /** Explicit independent same-version ranked read host; ordinary bootstrap never installs. */
    public synchronized void bindPrivateOfficialQualification(OfficialQualificationResolver authority) {
        if (officialQualification != null) throw new IllegalStateException("Official ranked read already qualified");
        officialQualification = Objects.requireNonNull(authority);
    }

    /** Retains the original pin/owner resolver while checking its enrolled selected-read process. */
    public synchronized void bindPrivateOfficialQualification(OfficialQualificationResolver authority,
            BiPredicate<org.pangrova.protocol.v2.LanceOfficialIndexSpec,
                    NativeDatasetReadReceiptPort.OfficialReadTarget> qualifiedTarget) {
        Objects.requireNonNull(authority);
        Objects.requireNonNull(qualifiedTarget);
        bindPrivateOfficialQualification((query, key, snapshot, intent) ->
                authority.resolve(query, key, snapshot, intent)
                .filter(proof -> qualifiedTarget.test(intent.getSpec(), proof.worker())));
    }

    Optional<OfficialQualification> officialQualification(QuerySession query, SourceTableKey key,
            AcceptedSourceSnapshot snapshot,
            org.pangrova.protocol.v2.LanceOfficialIndexReadIntent intent) {
        var current = officialQualification;
        if (current == null || query.queryAuthority().isEmpty()) return Optional.empty();
        return current.resolve(query, key, snapshot, intent).filter(proof ->
                proof.owner() == query.queryAuthority().orElseThrow() && !proof.owner().isClosed()
                        && proof.publication().equals(SourceRetentionIdentity.from(snapshot)));
    }

    private volatile Function<CatalogDescriptor, Optional<RealtimeEventHistoryAuthority.ReadPlanner>> history;

    /** Only the enrolled retained-history release may install this private reader. */
    public synchronized void bindRealtimeHistory(
            Function<CatalogDescriptor, Optional<RealtimeEventHistoryAuthority.ReadPlanner>> authority) {
        if (history != null) throw new IllegalStateException("Retained event history owner already installed");
        history = Objects.requireNonNull(authority);
    }

    public Optional<RealtimeEventHistoryAuthority.ReadPlanner> realtimeHistoryForCatalog(CatalogDescriptor catalog) {
        var installed = history;
        return installed == null ? Optional.empty() : installed.apply(catalog);
    }

    public void bind(Function<CatalogDescriptor, Optional<NativeDatasetReadReceiptPort>> authority) {
        this.resolver = Objects.requireNonNull(authority, "authority must not be null");
    }

    public Optional<NativeDatasetReadReceiptPort> forCatalog(CatalogDescriptor catalog) {
        var current = resolver;
        return current == null ? Optional.empty() : current.apply(catalog);
    }
}
