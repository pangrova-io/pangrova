package org.pangrova.worker.bootstrap.ownership;

import org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification;
import org.pangrova.protocol.stage.ExactStagePreparationQualification;
import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.common.concurrency.NotThreadSafe;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessReadRole;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessVersionedRole;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.dataset.OrdinaryPublicationControl;
import org.pangrova.worker.resource.memory.RootMemoryPool;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.resource.tenant.TenantResourceTracker;
import org.pangrova.protocol.v2.ExchangeInputBinding;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.shuffle.exchange.ExchangeTransport;
import org.pangrova.worker.PangrovaWorker;
import org.pangrova.worker.buffer.ShuffleBufferManager;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.catalog.CatalogResourceResolver;
import org.pangrova.worker.write.NativeWriteExecutor;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.execution.WorkerExecutedTaskBackend;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;
import org.pangrova.observability.sdk.metrics.runtime.NativeMetricsPublisher;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Mutable holder for components created during Worker bootstrap phases. Each sub-bootstrap writes
 * its outputs here; downstream phases read them.
 *
 * <p>Assembly and cleanup writes are serialized by WorkerBootstrapLifecycle. Readiness and
 * heartbeat callbacks read installed owners after publication. Dynamic registration belongs to
 * the heartbeat scheduler, which must drain before cleanup mutates these references.</p>
 *
 * <p>Internal to Worker assembly; not a public extension API.</p>
 */
@NotThreadSafe
public final class WorkerComponentRefs {

    private org.pangrova.common.lifecycle.ProcessIncarnationStore admissionIncarnation;

    public org.pangrova.common.lifecycle.ProcessIncarnationStore admissionIncarnation() { return admissionIncarnation; }
    public void setAdmissionIncarnation(org.pangrova.common.lifecycle.ProcessIncarnationStore value) {
        admissionIncarnation = value;
    }

    private boolean nativeAvailable;
    private ResourceManager resourceManager;
    private RootMemoryPool rootMemoryPool;
    private NodeMemoryPool nodeMemoryPool;
    private org.pangrova.worker.resource.memory.ShuffleServiceMemoryLease shuffleServiceMemoryLease;
    private TaskManager taskManager;
    private WorkerTaskOwnership taskOwnership;
    private Runnable closeStatusReporter;
    private volatile java.util.function.Consumer<ReportWorkerSoftTelemetryRequest> telemetry;
    private java.util.Optional<OrdinaryPublicationControl.Transport> publicationTransport = java.util.Optional.empty();
    private java.util.Optional<org.pangrova.worker.dataset.NativeRealtimeEventControl.OriginalProof> eventProof =
            java.util.Optional.empty();
    private java.util.Optional<org.pangrova.worker.dataset.NativeRealtimeHistoryControl.Qualification>
            realtimeHistoryQualification = java.util.Optional.empty();
    private java.util.Optional<org.pangrova.protocol.catalog.LanceOssBlobReadQualification>
            originalOssBlobReadQualification = java.util.Optional.empty();
    private java.util.Optional<org.pangrova.protocol.catalog.LanceOssStableMutationQualification>
            originalOssMutationQualification = java.util.Optional.empty();

    public java.util.Optional<org.pangrova.protocol.catalog.LanceOssStableMutationQualification>
            originalOssMutationQualification() {
        return originalOssMutationQualification;
    }

    /** Bind stable mutations to the selected original OSS reader before this Worker accepts tasks. */
    public void installOriginalOssMutationQualification(
            org.pangrova.protocol.catalog.LanceOssStableMutationQualification qualification) {
        if (originalOssSelectedQualification.isEmpty() || originalOssMutationQualification.isPresent()) {
            throw new IllegalStateException("OSS mutation requires one original selected reader");
        }
        originalOssMutationQualification = java.util.Optional.of(qualification);
    }

    private java.util.Optional<org.pangrova.protocol.catalog.LanceOssSelectedReadQualification>
            originalOssSelectedQualification = java.util.Optional.empty();
    private java.util.Optional<WorkerLanceFinalizationDeployment> lanceFinalization = java.util.Optional.empty();

    public java.util.Optional<WorkerLanceFinalizationDeployment> lanceFinalization() {
        return lanceFinalization;
    }

    /** The independently accepted role is immutable across this Worker process. */
    public void installLanceFinalization(WorkerLanceFinalizationDeployment deployment) {
        if (lanceFinalization.isPresent()) throw new IllegalStateException("Lance finalization already installed");
        lanceFinalization = java.util.Optional.of(deployment);
    }

    private java.util.Optional<WorkerLanceRecordedPlanningDeployment> lanceRecordedPlanning =
            java.util.Optional.empty();

    public java.util.Optional<WorkerLanceRecordedPlanningDeployment> lanceRecordedPlanning() {
        return lanceRecordedPlanning;
    }

    /** Retains the independently accepted planning role for this Worker process only. */
    public void installLanceRecordedPlanning(WorkerLanceRecordedPlanningDeployment deployment) {
        if (lanceRecordedPlanning.isPresent()) throw new IllegalStateException("Lance planner already installed");
        lanceRecordedPlanning = java.util.Optional.of(deployment);
    }

    private WorkerHttpServer httpServer;
    private AutoCloseable softTelemetrySender;
    private ScheduledExecutorService softTelemetryExecutor;
    private ScheduledExecutorService metricsExecutor;
    private PangrovaWorker worker;
    private NativeMetricsPublisher nativeMetricsPublisher;
    private org.pangrova.observability.sdk.metrics.WorkerMetrics workerMetrics;
    private ShuffleBufferManager shuffleBufferManager;
    public record MaterializationReadRole(
            org.pangrova.worker.task.admission.MaterializationReadVerifier verifier, AutoCloseable provider) {
        public MaterializationReadRole {
            java.util.Objects.requireNonNull(verifier);
            java.util.Objects.requireNonNull(provider);
        }
    }

    private java.util.Optional<org.pangrova.worker.task.admission.MaterializationEmptyVerifier> materializationEmptyVerifier =
            java.util.Optional.empty();
    public synchronized void installMaterializationEmptyVerifier(org.pangrova.worker.task.admission.MaterializationEmptyVerifier verifier){
        if(materializationEmptyVerifier.isPresent())throw new IllegalStateException("Original empty verification already installed");
        materializationEmptyVerifier=java.util.Optional.of(java.util.Objects.requireNonNull(verifier));
    }
    public synchronized java.util.Optional<org.pangrova.worker.task.admission.MaterializationEmptyVerifier> materializationEmptyVerifier(){
        return materializationEmptyVerifier;
    }

    private java.util.Optional<MaterializationReadRole> materializationReadRole = java.util.Optional.empty();

    public synchronized void installMaterializationReadRole(MaterializationReadRole role) {
        if (materializationReadRole.isPresent()) throw new IllegalStateException("Native materialization role already installed");
        materializationReadRole = java.util.Optional.of(java.util.Objects.requireNonNull(role));
    }

    public synchronized java.util.Optional<MaterializationReadRole> materializationReadRole() {
        return materializationReadRole;
    }

    public synchronized void closeMaterializationReadRole() {
        var role = materializationReadRole;
        materializationReadRole = java.util.Optional.empty();
        if (role.isPresent()) {
            try { role.orElseThrow().provider().close(); }
            catch (Exception failure) { throw new IllegalStateException("Cannot close original Native proof reader", failure); }
        }
    }

    private AutoCloseable cdcConsumer;
    private final List<WorkerExecutedTaskBackend> workerExecutedTaskBackends = new ArrayList<>();
    private volatile int resultServerPort = -1;

    // -- Accessors --

    public boolean nativeAvailable() {
        return nativeAvailable;
    }

    public void setNativeAvailable(boolean v) {
        this.nativeAvailable = v;
    }

    public ResourceManager resourceManager() {
        return resourceManager;
    }

    public void setResourceManager(ResourceManager v) {
        this.resourceManager = v;
    }


    public RootMemoryPool rootMemoryPool() {
        return rootMemoryPool;
    }

    public void setRootMemoryPool(RootMemoryPool v) {
        this.rootMemoryPool = v;
    }

    public NodeMemoryPool nodeMemoryPool() {
        return nodeMemoryPool;
    }

    public void setNodeMemoryPool(NodeMemoryPool v) {
        this.nodeMemoryPool = v;
    }

    public org.pangrova.worker.resource.memory.ShuffleServiceMemoryLease
            shuffleServiceMemoryLease() {
        return shuffleServiceMemoryLease;
    }

    public void setShuffleServiceMemoryLease(
            org.pangrova.worker.resource.memory.ShuffleServiceMemoryLease v) {
        this.shuffleServiceMemoryLease = v;
    }

    public TaskManager taskManager() {
        return taskManager;
    }

    /** Retains the original status reporter and its private proof transports. */
    public void retainStatusReporter(RemoteTaskStatusReporter reporter) {
        closeStatusReporter = reporter::close;
        telemetry = reporter::offerWorkerTelemetry;
        publicationTransport = reporter.ordinaryPublicationTransport();
        eventProof = reporter.realtimeEventProof();
        officialIndexProof = reporter.officialIndexProof();
        scalarIndexProof = reporter.scalarIndexProof();
    }

    public java.util.Optional<OrdinaryPublicationControl.Transport> ordinaryPublicationTransport() {
        return publicationTransport;
    }

    public java.util.Optional<org.pangrova.worker.dataset.NativeRealtimeEventControl.OriginalProof>
            realtimeEventProof() {
        return eventProof;
    }

    public java.util.Optional<org.pangrova.worker.dataset.NativeRealtimeHistoryControl.Qualification>
            realtimeHistoryQualification() {
        return realtimeHistoryQualification;
    }

    private org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.Enrollment retainedBlobEnrollment;

    /** A public provider role can use typed Flight only with the same independently enrolled typed source. */
    public java.util.Optional<org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.Enrollment>
            retainedBlobEnrollment() {
        return java.util.Optional.ofNullable(retainedBlobEnrollment).map(original ->
                retainedBlobExtentEnrollment().filter(extent -> extent.cohort().startsWith("LANCE:OSS:")
                        ? original.ossAcceptanceSha256().isPresent() : original.s3AcceptanceSha256().isPresent())
                        .map(original::withExtent).orElse(original));
    }

    public void setRetainedBlobEnrollment(
            org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.Enrollment enrolled) {
        if (retainedBlobEnrollment != null) throw new IllegalStateException("Retained Blob Flight already enrolled");
        retainedBlobEnrollment = java.util.Objects.requireNonNull(enrolled);
    }

    private org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment retainedBlobExtent;

    public java.util.Optional<org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment>
            retainedBlobExtentEnrollment() {
        return java.util.Optional.ofNullable(retainedBlobExtent);
    }

    public void setRetainedBlobExtentEnrollment(
            org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment enrolled) {
        if (retainedBlobExtent != null) throw new IllegalStateException("Original extent Worker already enrolled");
        retainedBlobExtent = java.util.Objects.requireNonNull(enrolled);
    }

    /** Install the existing independently qualified history read owner. */
    public void setRealtimeHistoryQualification(
            org.pangrova.worker.dataset.NativeRealtimeHistoryControl.Qualification qualification) {
        if (realtimeHistoryQualification.isPresent()) {
            throw new IllegalStateException("Original retained event read already qualified");
        }
        realtimeHistoryQualification = java.util.Optional.of(qualification);
    }

    public java.util.Optional<org.pangrova.protocol.catalog.LanceOssBlobReadQualification>
            originalOssBlobReadQualification() {
        return originalOssBlobReadQualification;
    }

    /** Install the original independently qualified OSS read owner once. */
    public void installOriginalOssBlobReadQualification(
            org.pangrova.protocol.catalog.LanceOssBlobReadQualification qualification) {
        if (originalOssBlobReadQualification.isPresent()) {
            throw new IllegalStateException("Original OSS Blob read already qualified");
        }
        originalOssBlobReadQualification = java.util.Optional.of(qualification);
    }

    public java.util.Optional<org.pangrova.protocol.catalog.LanceOssSelectedReadQualification>
            originalOssSelectedQualification() {
        return originalOssSelectedQualification;
    }

    /** Installs the exact signed selected-partition role once for the original Worker. */
    public void installOriginalOssSelectedQualification(
            org.pangrova.protocol.catalog.LanceOssSelectedReadQualification qualification) {
        if (originalOssSelectedQualification.isPresent()) {
            throw new IllegalStateException("Original OSS Dataset read is already qualified");
        }
        originalOssSelectedQualification = java.util.Optional.of(qualification);
    }

    private java.util.Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification>
            originalOssTensorQualification = java.util.Optional.empty();

    public java.util.Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification>
            originalOssTensorQualification() { return originalOssTensorQualification; }

    /**
     * Installs the separate public tensor role over the already verified exact source-reader role.
     *
     * @param role independently qualified tensor read role
     */
    public void installOriginalOssTensorQualification(
            org.pangrova.protocol.catalog.LanceOssTensorReadQualification role) {
        if (originalOssTensorQualification.isPresent()
                || originalOssSelectedQualification.filter(role.selected()::equals).isEmpty()) {
            throw new IllegalStateException("OSS tensor requires its exact installed selected role");
        }
        originalOssTensorQualification = java.util.Optional.of(role);
    }

    private java.util.Optional<WorkerFrozenStageReadDeployment> frozenStageRead = java.util.Optional.empty();

    public java.util.Optional<WorkerFrozenStageReadDeployment> frozenStageRead() {
        return frozenStageRead;
    }

    /** Holds the separately accepted frozen FILE read installation for this Worker lifetime. */
    public void installFrozenStageRead(WorkerFrozenStageReadDeployment deployment) {
        if (frozenStageRead.isPresent()) throw new IllegalStateException("Frozen FILE read already installed");
        frozenStageRead = java.util.Optional.of(deployment);
    }

    private java.util.Optional<WorkerRetainedStageFileDeployment> retainedStageFileRead = java.util.Optional.empty();

    public java.util.Optional<WorkerRetainedStageFileDeployment> retainedStageFileRead() {
        return retainedStageFileRead;
    }

    /** Holds this role independently of the frozen publication read owner. */
    public void installRetainedStageFileRead(WorkerRetainedStageFileDeployment deployment) {
        if (retainedStageFileRead.isPresent()) throw new IllegalStateException("Retained FILE read already installed");
        retainedStageFileRead = java.util.Optional.of(deployment);
    }

    private java.util.Optional<ExactStagePreparationQualification> exactStagePreparation = java.util.Optional.empty();

    public java.util.Optional<ExactStagePreparationQualification> exactStagePreparation() {
        return exactStagePreparation;
    }

    /** The installed Stage mode is immutable throughout the registered process lifetime. */
    public void installExactStagePreparation(ExactStagePreparationQualification role) {
        if (exactStagePreparation.isPresent()) {
            throw new IllegalStateException("Exact FILE preparation was already installed");
        }
        exactStagePreparation = java.util.Optional.of(role);
    }

    private java.util.Optional<PaimonSnapshotHistoryQualification> paimonSnapshotHistory =
            java.util.Optional.empty();

    public java.util.Optional<PaimonSnapshotHistoryQualification> paimonSnapshotHistory() {
        return paimonSnapshotHistory;
    }

    /** Set the separate packaged history role before the original task executor starts. */
    public void installPaimonSnapshotHistory(PaimonSnapshotHistoryQualification role) {
        if (paimonSnapshotHistory.isPresent()) {
            throw new IllegalStateException("Paimon snapshot history qualification is already installed");
        }
        paimonSnapshotHistory = java.util.Optional.of(role);
    }

    private java.util.Optional<org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification> paimonOssLogicalRead =
            java.util.Optional.empty();

    public java.util.Optional<org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification> paimonOssLogicalRead() {
        return paimonOssLogicalRead;
    }

    /** Installs an independent original read role before Native task admission. */
    public void installPaimonOssLogicalRead(org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification role) {
        if (paimonOssLogicalRead.isPresent()) {
            throw new IllegalStateException("Original Paimon OSS logical read already qualified");
        }
        paimonOssLogicalRead = java.util.Optional.of(role);
    }

    private java.util.Optional<org.pangrova.protocol.catalog.ExternalLanceReadQualification> externalLanceRead =
            java.util.Optional.empty();

    public java.util.Optional<org.pangrova.protocol.catalog.ExternalLanceReadQualification> externalLanceRead() {
        return externalLanceRead;
    }

    /** Installs the independent external Lance profile once before Worker startup. */
    public void installExternalLanceRead(org.pangrova.protocol.catalog.ExternalLanceReadQualification role) {
        if (externalLanceRead.isPresent()) {
            throw new IllegalStateException("Original external Lance READ already configured");
        }
        externalLanceRead = java.util.Optional.of(role);
    }

    private java.util.Optional<org.pangrova.protocol.catalog.ExternalPaimonReadQualification> externalPaimonRead =
            java.util.Optional.empty();

    public java.util.Optional<org.pangrova.protocol.catalog.ExternalPaimonReadQualification> externalPaimonRead() {
        return externalPaimonRead;
    }

    /** Installs the independent external Paimon profile once before Worker startup. */
    public void installExternalPaimonRead(org.pangrova.protocol.catalog.ExternalPaimonReadQualification role) {
        if (externalPaimonRead.isPresent()) {
            throw new IllegalStateException("Original external Paimon READ already configured");
        }
        externalPaimonRead = java.util.Optional.of(role);
    }

    private java.util.Optional<org.pangrova.protocol.catalog.IcebergMixedReadQualification> icebergMixedRead =
            java.util.Optional.empty();

    public java.util.Optional<org.pangrova.protocol.catalog.IcebergMixedReadQualification> icebergMixedRead() {
        return icebergMixedRead;
    }

    /** Installs the independent mix profile once before Worker startup. */
    public void installIcebergMixedRead(org.pangrova.protocol.catalog.IcebergMixedReadQualification role) {
        if (icebergMixedRead.isPresent()) {
            throw new IllegalStateException("Original Iceberg mixed READ already configured");
        }
        icebergMixedRead = java.util.Optional.of(role);
    }

    private java.util.Optional<GeneratedValuesWriteEnrollment> generatedValuesWrite = java.util.Optional.empty();

    public java.util.Optional<GeneratedValuesWriteEnrollment> generatedValuesWrite() {
        return generatedValuesWrite;
    }

    /** Independent signed generated-value output enrollment, installed before task admission. */
    public void installGeneratedValuesWrite(GeneratedValuesWriteEnrollment enrollment) {
        if (generatedValuesWrite.isPresent()) throw new IllegalStateException("Generated values already configured");
        generatedValuesWrite = java.util.Optional.of(enrollment);
    }

    public record GeneratedValuesWriteEnrollment(String workerId, String inventorySha256,
            org.pangrova.worker.catalog.NativeGeneratedValueWriteQualification.OriginalOutputResolver originalOutput) {
        public GeneratedValuesWriteEnrollment {
            if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Missing Worker identity");
            org.pangrova.common.crypto.Sha256Digests.requireSha256(inventorySha256, "registered Native inventory");
            java.util.Objects.requireNonNull(originalOutput);
        }

        public void requireRegistered(String process, String encoded) {
            requireRegisteredArtifactRole(workerId, inventorySha256, process, encoded);
        }
    }

    private java.util.Optional<GeneratedValuesReadEnrollment> generatedValuesRead = java.util.Optional.empty();

    public java.util.Optional<GeneratedValuesReadEnrollment> generatedValuesRead() {
        return generatedValuesRead;
    }

    /** Only verified independent reader enrollment can install this role before admission. */
    public void installGeneratedValuesRead(GeneratedValuesReadEnrollment enrollment) {
        if (generatedValuesRead.isPresent()) {
            throw new IllegalStateException("Generated values reader already configured");
        }
        generatedValuesRead = java.util.Optional.of(enrollment);
    }

    public record GeneratedValuesReadEnrollment(String workerId, String inventorySha256,
            org.pangrova.worker.catalog.NativeGeneratedValuesReadQualification.OriginalReadResolver originalRead) {
        public GeneratedValuesReadEnrollment {
            if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Missing Worker identity");
            org.pangrova.common.crypto.Sha256Digests.requireSha256(inventorySha256, "registered Native inventory");
            java.util.Objects.requireNonNull(originalRead);
        }

        public void requireRegistered(String process, String encoded) {
            requireRegisteredArtifactRole(workerId, inventorySha256, process, encoded);
        }
    }

    private java.util.Optional<NativeIndexWriteEnrollment> nativeIndexWrite = java.util.Optional.empty();

    public java.util.Optional<NativeIndexWriteEnrollment> nativeIndexWrite() {
        return nativeIndexWrite;
    }

    /** Installed once, before task admission, by the trusted Worker host. */
    public void installNativeIndexWrite(NativeIndexWriteEnrollment enrollment) {
        if (nativeIndexWrite.isPresent()) {
            throw new IllegalStateException("Native index writer already configured");
        }
        nativeIndexWrite = java.util.Optional.of(enrollment);
    }

    public record NativeIndexWriteEnrollment(String workerId, String inventorySha256,
            org.pangrova.worker.catalog.NativeIndexWriteQualification.OriginalOutputResolver originalOutput) {
        public NativeIndexWriteEnrollment {
            if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Missing Worker identity");
            org.pangrova.common.crypto.Sha256Digests.requireSha256(inventorySha256, "registered Native inventory");
            java.util.Objects.requireNonNull(originalOutput);
        }

        public void requireRegistered(String process, String encoded) {
            requireRegisteredArtifactRole(workerId, inventorySha256, process, encoded);
        }
    }

    private java.util.Optional<GeneratedInputWitnessReadRole> generatedInputWitness =
            java.util.Optional.empty();

    public java.util.Optional<GeneratedInputWitnessReadRole> generatedInputWitness() {
        return generatedInputWitness;
    }

    public record GeneratedInputWitnessVersionedEnrollment(
            GeneratedInputWitnessVersionedRole role,
            java.util.function.Supplier<org.pangrova.protocol.v2.ObjectStoreExecutionBinding> storage) {
        public GeneratedInputWitnessVersionedEnrollment {
            java.util.Objects.requireNonNull(role);
            java.util.Objects.requireNonNull(storage);
        }
    }

    private java.util.Optional<GeneratedInputWitnessVersionedEnrollment> generatedInputWitnessVersioned =
            java.util.Optional.empty();

    public java.util.Optional<GeneratedInputWitnessVersionedEnrollment> generatedInputWitnessVersioned() {
        return generatedInputWitnessVersioned;
    }

    /** Only a verified independent remote startup may install the private read. */
    public void installGeneratedInputWitnessVersioned(GeneratedInputWitnessVersionedEnrollment enrollment) {
        if (generatedInputWitness.isPresent() || generatedInputWitnessVersioned.isPresent()) {
            throw new IllegalStateException("Generated witness already configured");
        }
        generatedInputWitnessVersioned = java.util.Optional.of(java.util.Objects.requireNonNull(enrollment));
    }

    /** Trusted startup only; ordinary source/index roles never install this proof. */
    public void installGeneratedInputWitness(GeneratedInputWitnessReadRole role) {
        if (generatedInputWitness.isPresent() || generatedInputWitnessVersioned.isPresent()) {
            throw new IllegalStateException("Generated witness already configured");
        }
        generatedInputWitness = java.util.Optional.of(java.util.Objects.requireNonNull(role));
    }

    private java.util.Optional<NativeIndexReadEnrollment> nativeIndexRead = java.util.Optional.empty();

    public java.util.Optional<NativeIndexReadEnrollment> nativeIndexRead() {
        return nativeIndexRead;
    }

    /** Written once by the trusted host before the Worker publishes its task owner. */
    public void installNativeIndexRead(NativeIndexReadEnrollment enrollment) {
        if (nativeIndexRead.isPresent()) {
            throw new IllegalStateException("Native index reader already configured");
        }
        nativeIndexRead = java.util.Optional.of(enrollment);
    }

    public record NativeIndexReadEnrollment(String workerId, String inventorySha256,
            org.pangrova.worker.catalog.NativeIndexReadQualification.OriginalReadResolver originalRead) {
        public NativeIndexReadEnrollment {
            if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Missing Worker identity");
            org.pangrova.common.crypto.Sha256Digests.requireSha256(inventorySha256, "registered Native inventory");
            java.util.Objects.requireNonNull(originalRead);
        }

        public void requireRegistered(String process, String encoded) {
            requireRegisteredArtifactRole(workerId, inventorySha256, process, encoded);
        }
    }

    private static void requireRegisteredArtifactRole(String workerId, String inventorySha256,
            String process, String encoded) {
        var inventory = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(encoded);
        if (!workerId.equals(process)
                || !org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current()
                        .equals(inventory.getProtocol())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(inventorySha256,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(inventory.toByteArray()))) {
            throw new IllegalStateException("Native artifact role differs from its enrolled Worker inventory");
        }
    }

    private java.util.Optional<org.pangrova.protocol.catalog.IcebergEqualityReadQualification> icebergEqualityRead =
            java.util.Optional.empty();

    public java.util.Optional<org.pangrova.protocol.catalog.IcebergEqualityReadQualification> icebergEqualityRead() {
        return icebergEqualityRead;
    }

    /** Installs the independently accepted profile once, before Native task admission. */
    public void installIcebergEqualityRead(org.pangrova.protocol.catalog.IcebergEqualityReadQualification role) {
        if (icebergEqualityRead.isPresent()) {
            throw new IllegalStateException("Iceberg equality READ is already qualified");
        }
        icebergEqualityRead = java.util.Optional.of(role);
    }

    private java.util.Map<LanceIndexQualificationRole,
            org.pangrova.protocol.catalog.LanceOfficialIndexQualification> officialIndexQualifications =
                    java.util.Map.of();
    private java.util.Optional<org.pangrova.worker.dataset.NativeOfficialIndexControl.OriginalProof>
            officialIndexProof = java.util.Optional.empty();

    public java.util.Optional<org.pangrova.worker.dataset.NativeOfficialIndexControl.OriginalProof>
            officialIndexProof() {
        return officialIndexProof;
    }

    public java.util.Optional<org.pangrova.protocol.catalog.LanceOfficialIndexQualification>
            officialIndexQualification(LanceIndexQualificationRole role) {
        return java.util.Optional.ofNullable(officialIndexQualifications.get(role));
    }

    /** One explicit immutable role composition before Native startup and registration. */
    public void installOfficialIndexQualifications(
            java.util.List<org.pangrova.protocol.catalog.LanceOfficialIndexQualification> roles) {
        if (!officialIndexQualifications.isEmpty() || roles.isEmpty()) {
            throw new IllegalStateException("Missing or already installed independent official index roles");
        }
        var qualifications = new java.util.EnumMap<LanceIndexQualificationRole,
                org.pangrova.protocol.catalog.LanceOfficialIndexQualification>(
                        LanceIndexQualificationRole.class);
        for (var role : roles) {
            if (qualifications.putIfAbsent(role.role(), role) != null) {
                throw new IllegalArgumentException("Duplicate official index role");
            }
        }
        officialIndexQualifications = java.util.Map.copyOf(qualifications);
    }

    private java.util.Optional<org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification>
            scalarIndexQualification = java.util.Optional.empty();
    private java.util.Optional<org.pangrova.worker.dataset.NativeScalarIndexControl.OriginalProof>
            scalarIndexProof = java.util.Optional.empty();

    public java.util.Optional<org.pangrova.worker.dataset.NativeScalarIndexControl.OriginalProof> scalarIndexProof() {
        return scalarIndexProof;
    }

    public java.util.Optional<org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification>
            scalarIndexQualification() {
        return scalarIndexQualification;
    }

    /** Installs only one signed scalar publication role for the original process. */
    public void installScalarIndexQualification(
            org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification role) {
        if (scalarIndexQualification.isPresent()) {
            throw new IllegalStateException("Original scalar index role is already installed");
        }
        scalarIndexQualification = java.util.Optional.of(role);
    }

    private java.util.Optional<org.pangrova.protocol.catalog.LanceScalarIndexReadQualification>
            scalarReadQualification = java.util.Optional.empty();

    public java.util.Optional<org.pangrova.protocol.catalog.LanceScalarIndexReadQualification>
            scalarReadQualification() {
        return scalarReadQualification;
    }

    /** Keeps selected read separate from scalar publication on this Worker. */
    public void installScalarReadQualification(org.pangrova.protocol.catalog.LanceScalarIndexReadQualification role) {
        if (scalarReadQualification.isPresent()) {
            throw new IllegalStateException("Original scalar index read is already qualified");
        }
        scalarReadQualification = java.util.Optional.of(role);
    }

    /** Prove the signed roles against the actual immutable inventory before registration. */
    public void requireOfficialIndexInventory() {
        if (officialIndexQualifications.isEmpty() && scalarIndexQualification.isEmpty()
                && scalarReadQualification.isEmpty()) return;
        var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                nativeCapabilityInventory());
        officialIndexQualifications.values().forEach(role -> role.requireInventory(actual));
        scalarIndexQualification.ifPresent(role -> role.requireInventory(actual));
        scalarReadQualification.ifPresent(role -> role.requireInventory(actual));
    }

    /** The sender borrows the private channel only for the lifetime of its owner. */
    public void offerWorkerTelemetry(ReportWorkerSoftTelemetryRequest report) {
        var offer = telemetry;
        if (offer != null) offer.accept(report);
    }

    /** Stops both original status reporting and its private publication transport. */
    public void closeStatusReporter() {
        if (closeStatusReporter == null) return;
        telemetry = null;
        publicationTransport = java.util.Optional.empty();
        eventProof = java.util.Optional.empty();
        officialIndexProof = java.util.Optional.empty();
        scalarIndexProof = java.util.Optional.empty();
        closeStatusReporter.run();
        closeStatusReporter = null;
    }

    public void setTaskManager(TaskManager v) {
        this.taskManager = v;
    }

    public WorkerTaskOwnership taskOwnership() {
        return taskOwnership;
    }

    /** Retains the new task bootstrap owner only after the previous owner has drained. */
    public void installTaskOwnership(WorkerTaskOwnership ownership) {
        if (taskOwnership != null && !taskOwnership.isDrained()) {
            throw new IllegalStateException("Previous task bootstrap owners have not drained");
        }
        taskOwnership = java.util.Objects.requireNonNull(ownership, "ownership");
    }

    public WorkerHttpServer httpServer() {
        return httpServer;
    }

    public void setHttpServer(WorkerHttpServer v) {
        this.httpServer = v;
    }

    public AutoCloseable softTelemetrySender() {
        return softTelemetrySender;
    }

    public void setSoftTelemetrySender(AutoCloseable v) {
        this.softTelemetrySender = v;
    }

    public ScheduledExecutorService softTelemetryExecutor() {
        return softTelemetryExecutor;
    }

    public void setSoftTelemetryExecutor(ScheduledExecutorService v) {
        this.softTelemetryExecutor = v;
    }

    public ScheduledExecutorService metricsExecutor() {
        return metricsExecutor;
    }

    public void setMetricsExecutor(ScheduledExecutorService v) {
        this.metricsExecutor = v;
    }

    public org.pangrova.observability.sdk.metrics.WorkerMetrics workerMetrics() {
        return workerMetrics;
    }

    public void setWorkerMetrics(org.pangrova.observability.sdk.metrics.WorkerMetrics v) {
        this.workerMetrics = v;
    }

    public PangrovaWorker worker() {
        return worker;
    }

    public void setWorker(PangrovaWorker v) {
        this.worker = v;
    }

    private org.pangrova.worker.bootstrap.membership.WorkerMembership metaMembership;

    public org.pangrova.worker.bootstrap.membership.WorkerMembership metaMembership() {
        return metaMembership;
    }

    public void setMetaMembership(org.pangrova.worker.bootstrap.membership.WorkerMembership v) {
        this.metaMembership = v;
    }

    /** Registration and task admission share the same live Meta process identity. */
    public org.pangrova.worker.bootstrap.membership.WorkerMembership requireMetaMembership() {
        if (metaMembership == null) {
            throw new IllegalStateException("Worker requires MetaServer membership");
        }
        return metaMembership;
    }

    public NativeMetricsPublisher nativeMetricsPublisher() {
        return nativeMetricsPublisher;
    }

    public void setNativeMetricsPublisher(NativeMetricsPublisher v) {
        this.nativeMetricsPublisher = v;
    }


    public ShuffleBufferManager shuffleBufferManager() {
        return shuffleBufferManager;
    }

    public void setShuffleBufferManager(ShuffleBufferManager v) {
        this.shuffleBufferManager = v;
    }




    public AutoCloseable cdcConsumer() {
        return cdcConsumer;
    }

    public void setCdcConsumer(AutoCloseable v) {
        this.cdcConsumer = v;
    }

    /** Returns the pending JVM backends until task bootstrap takes ownership. */
    public List<WorkerExecutedTaskBackend> workerExecutedTaskBackends() {
        return List.copyOf(workerExecutedTaskBackends);
    }

    /** Accepts a distinct backend owner only when all of its task-kind claims are disjoint. */
    public void addWorkerExecutedTaskBackend(WorkerExecutedTaskBackend backend) {
        Objects.requireNonNull(backend, "backend");
        for (var existing : workerExecutedTaskBackends) {
            if (existing == backend) {
                throw new IllegalStateException("Worker-executed task backend already installed");
            }
            for (var kind : TaskKind.values()) {
                if (existing.supports(kind) && backend.supports(kind)) {
                    throw new IllegalStateException("Multiple Worker backends claim task kind " + kind
                            + "; exactly one owner is required");
                }
            }
        }
        workerExecutedTaskBackends.add(backend);
    }

    /** Forget only the exact owner that was transferred or successfully closed. */
    public void removeWorkerExecutedTaskBackend(WorkerExecutedTaskBackend backend) {
        workerExecutedTaskBackends.removeIf(candidate -> candidate == backend);
    }

    public int resultServerPort() {
        return resultServerPort;
    }

    public void setResultServerPort(int v) {
        this.resultServerPort = v;
    }

    // F-CHAIN-CACHE-02: bounded LRU of recently-accessed file paths,
    // sampled into the heartbeat so the coordinator scheduler can route
    // splits to workers that have already touched the corresponding files.
    private org.pangrova.worker.cache.RecentFileAccessTracker recentFileAccessTracker;

    public org.pangrova.worker.cache.RecentFileAccessTracker recentFileAccessTracker() {
        return recentFileAccessTracker;
    }

    public void setRecentFileAccessTracker(org.pangrova.worker.cache.RecentFileAccessTracker v) {
        this.recentFileAccessTracker = v;
    }

    private org.pangrova.worker.function.NativeFunctionCallbacks nativeFunctionCallbacks;
    private final NativeFunctionResources nativeFunctionResources = new NativeFunctionResources();

    public org.pangrova.worker.function.NativeFunctionCallbacks nativeFunctionCallbacks() {
        return nativeFunctionCallbacks;
    }

    public void setNativeFunctionCallbacks(org.pangrova.worker.function.NativeFunctionCallbacks v) {
        this.nativeFunctionCallbacks = v;
    }

    public java.util.List<AutoCloseable> nativeFunctionResources() {
        return nativeFunctionResources.snapshot();
    }

    /** Retains a discovered factory before invoking any of its initialization methods. */
    public void retainNativeFunctionResource(AutoCloseable resource) {
        nativeFunctionResources.retain(resource);
    }

    /** Removes only successfully closed factories; failed owners remain retryable. */
    public void closeNativeFunctionResources() {
        nativeFunctionResources.close();
    }

    private ExchangeTransport<TaskAttemptId, ExchangeInputBinding> exchangeTransport;

    private NativeWriteExecutor nativeWriteExecutor;

    private CatalogResourceResolver catalogResourceResolver;

    // Base64-encoded canonical v2 CapabilityInventory. Kept as the exact
    // protobuf payload for Coordinator scheduling and HA registry recovery.
    private volatile String nativeCapabilityInventory;

    public ExchangeTransport<TaskAttemptId, ExchangeInputBinding> exchangeTransport() {
        return exchangeTransport;
    }

    public void setExchangeTransport(ExchangeTransport<TaskAttemptId, ExchangeInputBinding> v) {
        this.exchangeTransport = v;
    }

    public NativeWriteExecutor nativeWriteExecutor() {
        return nativeWriteExecutor;
    }

    public void setNativeWriteExecutor(NativeWriteExecutor v) {
        this.nativeWriteExecutor = v;
    }

    public CatalogResourceResolver catalogResourceResolver() {
        return catalogResourceResolver;
    }

    public void setCatalogResourceResolver(CatalogResourceResolver v) {
        this.catalogResourceResolver = v;
    }

    public String nativeCapabilityInventory() {
        return nativeCapabilityInventory;
    }

    public void setNativeCapabilityInventory(String v) {
        this.nativeCapabilityInventory = v;
    }

    // Process-local HMAC key material for producer-issued shuffle tickets.
    // The Coordinator and consuming workers never receive these raw bytes.
    private byte[] shuffleHmacCurrentKey;
    private byte[] shuffleHmacPreviousKey;

    public byte[] shuffleHmacCurrentKey() {
        return shuffleHmacCurrentKey == null ? null : shuffleHmacCurrentKey.clone();
    }

    public void setShuffleHmacCurrentKey(byte[] v) {
        this.shuffleHmacCurrentKey = v == null ? null : v.clone();
    }

    public byte[] shuffleHmacPreviousKey() {
        return shuffleHmacPreviousKey == null ? null : shuffleHmacPreviousKey.clone();
    }

    public void setShuffleHmacPreviousKey(byte[] v) {
        this.shuffleHmacPreviousKey = v == null ? null : v.clone();
    }

    private TenantResourceTracker tenantResourceTracker;

    public TenantResourceTracker tenantResourceTracker() {
        return tenantResourceTracker;
    }

    public void setTenantResourceTracker(TenantResourceTracker v) {
        this.tenantResourceTracker = v;
    }

    // Task 148: shared MemoryArbitrator so NativeMemoryCoordinator and
    // WorkerResourceBootstrap use a single unified memory budget.
    private org.pangrova.worker.resource.memory.MemoryArbitrator memoryArbitrator;
    private org.pangrova.worker.memory.AllocationListener nativeAllocationListener;

    public org.pangrova.worker.memory.AllocationListener nativeAllocationListener() {
        return nativeAllocationListener;
    }

    public void setNativeAllocationListener(org.pangrova.worker.memory.AllocationListener listener) {
        this.nativeAllocationListener = listener;
    }

    public org.pangrova.worker.resource.memory.MemoryArbitrator memoryArbitrator() {
        return memoryArbitrator;
    }

    public void setMemoryArbitrator(org.pangrova.worker.resource.memory.MemoryArbitrator v) {
        this.memoryArbitrator = v;
    }
}
