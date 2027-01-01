package org.pangrova.worker.execution;

import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.worker.exception.NativeTaskCreationFailure;
import org.pangrova.protocol.execution.AiTaskLifecycle;
import org.pangrova.worker.function.WorkerCallbackProviders;

import org.pangrova.shuffle.api.worker.ShuffleProducerSession;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.ValidatedTaskSubmission;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.common.concurrency.ThreadSafe;

import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.jni.OrdinaryFileTransport;
import org.pangrova.worker.jni.NativeMultipartCallbacks;
import org.pangrova.generation.api.execution.GenerationMultipartControl;
import org.pangrova.worker.exception.NativeRuntimeException;
import org.pangrova.worker.exception.NativeOperationRetiredException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Sole {@link TaskExecutor} implementation -- delegates every call to {@link NativeRuntime} static
 * native methods.
 *
 * <p>Data-plane operations (result batches, shuffle batches, exchange batches) are handled entirely
 * by C++ data exchange servers. Java only issues control-plane commands via {@link
 * #executeCommand}.</p>
 *
 * <p>Implements {@link AutoCloseable} to ensure native resources are released. The {@link #close()}
 * method calls {@link NativeRuntime#nativeReleaseExecutor} if a task handle is active.</p>
 *
 * <p>Requires {@link NativeRuntime#initNativeRuntime} to have been called before any JNI method is
 * invoked. In production, this is guaranteed by {@code NativeRuntimeBootstrap} running before
 * {@code WorkerTaskBootstrap}.</p>
 *
 * <p>Short-lock operation leases protect each exact creation owner without holding locks during JNI
 * or remote cleanup. Exclusive cleanup claims join actual entered operations outside locks. The
 * lifecycle lock seals public admission; close then joins admitted creation transactions and
 * operations.</p>
 */
@ThreadSafe
public final class NativeTaskExecutor implements TaskExecutor, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(NativeTaskExecutor.class);

    private final ShuffleProducerSession<TaskRequest> externalShuffleEgress;
    private final AiTaskLifecycle aiLifecycle;
    private final NativeCreationOwners creationOwners = new NativeCreationOwners();
    private final NativeOperationLifetime globalOperations = new NativeOperationLifetime();

    private volatile org.pangrova.worker.catalog.NativeIndexWriteQualification nativeIndexWrite;
    private volatile org.pangrova.worker.catalog.NativeGeneratedValueWriteQualification generatedValueWrite;
    private volatile java.util.function.BiFunction<TaskRequest, TaskRequest, TaskRequest>
            prepareGeneratedValuesRead;

    /** Independent signed generated value reader; only trusted Worker startup can install it once. */
    public synchronized void installGeneratedValuesRead(
            org.pangrova.worker.catalog.NativeGeneratedValuesReadQualification qualification) {
        if (prepareGeneratedValuesRead != null) {
            throw new IllegalStateException("Generated values reader already installed");
        }
        prepareGeneratedValuesRead = java.util.Objects.requireNonNull(qualification)::appendTo;
    }

    /** Installs the separately signed generated value storage writer, never an index role. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installGeneratedValueWrite(
            org.pangrova.worker.catalog.NativeGeneratedValueWriteQualification qualification) {
        if (generatedValueWrite != null) throw new IllegalStateException("Generated value writer already installed");
        generatedValueWrite = java.util.Objects.requireNonNull(qualification);
    }
    private volatile java.util.function.Consumer<SubmitTaskRequest> materializationReadAdmission;
    private volatile java.util.function.Consumer<SubmitTaskRequest> materializationEmptyAdmission;
    public synchronized void installMaterializationEmptyAdmission(java.util.function.Consumer<SubmitTaskRequest> verifier) {
        if (materializationEmptyAdmission!=null) throw new IllegalStateException("Native empty verifier already configured");
        materializationEmptyAdmission=java.util.Objects.requireNonNull(verifier);
    }

    public synchronized void installMaterializationReadAdmission(java.util.function.Consumer<SubmitTaskRequest> verifier) {
        if (materializationReadAdmission != null) throw new IllegalStateException("Materialization Native read role installed twice");
        materializationReadAdmission = java.util.Objects.requireNonNull(verifier);
    }

    private volatile java.util.function.Function<SubmitTaskRequest,org.pangrova.worker.task.admission.LanceQualityOriginal> lanceQualityRead;
    public synchronized void installLanceQualityRead(java.util.function.Function<SubmitTaskRequest,org.pangrova.worker.task.admission.LanceQualityOriginal> selected) {
        if(lanceQualityRead!=null)throw new IllegalStateException("Lance quality reader already installed");
        lanceQualityRead=java.util.Objects.requireNonNull(selected);
    }
    private volatile java.util.function.Function<SubmitTaskRequest,org.pangrova.worker.task.admission.OrdinaryLanceOriginal> ordinaryLanceRead;
    public synchronized void installOrdinaryLanceRead(java.util.function.Function<SubmitTaskRequest,org.pangrova.worker.task.admission.OrdinaryLanceOriginal> selected) {
        if(ordinaryLanceRead!=null)throw new IllegalStateException("Protected Lance reader already installed");
        ordinaryLanceRead=java.util.Objects.requireNonNull(selected);
    }
    private volatile java.util.function.Function<SubmitTaskRequest,org.pangrova.worker.task.admission.ProtectedLanceOriginal> protectedLanceRead;
    public synchronized void installProtectedLanceRead(java.util.function.Function<SubmitTaskRequest,org.pangrova.worker.task.admission.ProtectedLanceOriginal> selected) {
        if(protectedLanceRead!=null)throw new IllegalStateException("Protected Lance reader already installed");
        protectedLanceRead=java.util.Objects.requireNonNull(selected);
    }

    private volatile org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner managedReadOwner;

    /** Borrow the same live execution fences as the task manager that admits this Worker. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installManagedReadOwner(
            org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner owner) {
        if (managedReadOwner != null) throw new IllegalStateException("Managed read owner already installed");
        managedReadOwner = java.util.Objects.requireNonNull(owner);
    }

    @org.pangrova.common.api.annotation.Internal
    public synchronized void installNativeIndexWrite(
            org.pangrova.worker.catalog.NativeIndexWriteQualification qualification) {
        if (nativeIndexWrite != null) throw new IllegalStateException("Native index writer already installed");
        nativeIndexWrite = java.util.Objects.requireNonNull(qualification);
    }

    private volatile java.util.function.BiFunction<TaskRequest,
            org.pangrova.worker.catalog.WorkerCatalogRuntime, TaskRequest> prepareNativeIndexRead;

    @org.pangrova.common.api.annotation.Internal
    public synchronized void installNativeIndexRead(
            org.pangrova.worker.catalog.NativeIndexReadQualification qualification) {
        if (prepareNativeIndexRead != null) throw new IllegalStateException("Native index reader already installed");
        prepareNativeIndexRead = java.util.Objects.requireNonNull(qualification)::prepare;
    }

    private volatile org.pangrova.worker.catalog.NativeScalarReadTaskQualification scalarReadQualification;
    private volatile org.pangrova.worker.catalog.NativeOfficialReadTaskQualification officialReadQualification;
    private volatile org.pangrova.worker.catalog.NativeRealtimeHistoryReadTaskQualification historyReadQualification;
    private volatile org.pangrova.worker.catalog.NativeRetainedBlobResultQualification retainedBlobResult;
    private volatile org.pangrova.worker.catalog.NativeGeneratedInputWitnessQualification generatedInputWitness;
    private volatile org.pangrova.worker.catalog.NativePaimonOssLogicalReadQualification paimonOssLogicalRead;
    private volatile org.pangrova.worker.catalog.NativeIcebergEqualityReadQualification icebergEqualityRead;
    private volatile org.pangrova.worker.catalog.NativeIcebergEqualityReadQualification icebergMixedRead;
    private volatile org.pangrova.worker.catalog.NativePaimonSnapshotHistoryQualification paimonSnapshotHistory;

    private volatile org.pangrova.worker.catalog.NativeLanceOssSelectedReadTask ossSelectedRead;
    private volatile org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment extentRead;

    /** Explicit private qualification only; ordinary bootstrap never installs this owner. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void setScalarReadQualification(
            org.pangrova.worker.catalog.NativeScalarReadTaskQualification qualification) {
        if (scalarReadQualification != null) throw new IllegalStateException("Original scalar read already qualified");
        scalarReadQualification = java.util.Objects.requireNonNull(qualification);
    }

    /** Independent original ranked-read role; never inferred from the scalar or training role. */
    public synchronized void installOfficialReadQualification(
            org.pangrova.worker.catalog.NativeOfficialReadTaskQualification qualification) {
        if (officialReadQualification != null) {
            throw new IllegalStateException("Official ranked read already qualified");
        }
        officialReadQualification = java.util.Objects.requireNonNull(qualification);
    }

    /** Independent original immutable Dataset read qualification; no ordinary default. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installHistoryReadQualification(
            org.pangrova.worker.catalog.NativeRealtimeHistoryReadTaskQualification qualification) {
        if (historyReadQualification != null) {
            throw new IllegalStateException("Original retained event read already qualified");
        }
        historyReadQualification = java.util.Objects.requireNonNull(qualification);
    }

    /** A separate independently enrolled generated artifact reader, absent in ordinary bootstrap. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installGeneratedInputWitness(
            org.pangrova.worker.catalog.NativeGeneratedInputWitnessQualification qualification) {
        if (generatedInputWitness != null) {
            throw new IllegalStateException("Generated witness reader already installed");
        }
        generatedInputWitness = java.util.Objects.requireNonNull(qualification);
    }

    /** Install only the trusted, independently enrolled S3 Blob result role. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installRetainedBlobResultQualification(
            org.pangrova.worker.catalog.NativeRetainedBlobResultQualification qualification) {
        if (retainedBlobResult != null) {
            throw new IllegalStateException("Original retained Blob role already installed");
        }
        retainedBlobResult = java.util.Objects.requireNonNull(qualification);
    }

    /** Installs only the independently verified original Paimon OSS logical READ role. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installLanceOssSelectedRead(
            org.pangrova.worker.catalog.NativeLanceOssSelectedReadTask qualification) {
        if (ossSelectedRead != null) {
            throw new IllegalStateException("Original Lance OSS Dataset read is already installed");
        }
        ossSelectedRead = java.util.Objects.requireNonNull(qualification);
    }

    /** Same independently verified local extent role, no generic provider fallback. */
    public synchronized void installQualifiedExtentRead(
            org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment role) {
        if (extentRead != null) throw new IllegalStateException("Original extent read is already installed");
        extentRead = java.util.Objects.requireNonNull(role);
    }

    /** Installs the independently qualified retained history owner once. */
    public synchronized void installPaimonSnapshotHistory(
            org.pangrova.worker.catalog.NativePaimonSnapshotHistoryQualification qualification) {
        if (paimonSnapshotHistory != null) {
            throw new IllegalStateException("Paimon snapshot history qualification is already installed");
        }
        paimonSnapshotHistory = java.util.Objects.requireNonNull(qualification);
    }

    /** Installs the independent Paimon OSS logical-read role on the original executor. */
    public synchronized void installPaimonOssLogicalRead(
            org.pangrova.worker.catalog.NativePaimonOssLogicalReadQualification qualification) {
        if (paimonOssLogicalRead != null) {
            throw new IllegalStateException("Original Paimon OSS logical read already qualified");
        }
        paimonOssLogicalRead = java.util.Objects.requireNonNull(qualification);
    }

    /** Installs the independently accepted original Iceberg equality reader, never enabled by a request. */
    public synchronized void installIcebergEqualityRead(
            org.pangrova.worker.catalog.NativeIcebergEqualityReadQualification qualification) {
        if (icebergEqualityRead != null) {
            throw new IllegalStateException("Original Iceberg equality reader already qualified");
        }
        icebergEqualityRead = java.util.Objects.requireNonNull(qualification);
    }

    private volatile org.pangrova.worker.catalog.NativeExternalLanceRead externalLanceRead;

    /** Installs the external registration reader separately from managed Lance publications. */
    public synchronized void installExternalLanceRead(org.pangrova.worker.catalog.NativeExternalLanceRead reader) {
        if (externalLanceRead != null) throw new IllegalStateException("External Lance already installed");
        externalLanceRead = java.util.Objects.requireNonNull(reader);
    }

    private volatile org.pangrova.worker.catalog.NativeExternalPaimonRead externalPaimonRead;

    /** Installs the external registration reader separately from managed Paimon publications. */
    public synchronized void installExternalPaimonRead(org.pangrova.worker.catalog.NativeExternalPaimonRead reader) {
        if (externalPaimonRead != null) throw new IllegalStateException("External Paimon already installed");
        externalPaimonRead = java.util.Objects.requireNonNull(reader);
    }

    /** Independently installs the original version-two Iceberg mixed delete reader. */
    public synchronized void installIcebergMixedRead(
            org.pangrova.worker.catalog.NativeIcebergEqualityReadQualification qualification) {
        if (icebergMixedRead != null) {
            throw new IllegalStateException("Original Iceberg mixed reader already qualified");
        }
        icebergMixedRead = java.util.Objects.requireNonNull(qualification);
    }

    /** Serializes only in-memory admission with close; never held during JNI. */
    private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock();

    private volatile boolean closed = false;
    private volatile org.pangrova.worker.catalog.WorkerCatalogRuntime catalogRuntime;
    private volatile org.pangrova.worker.copy.CopyStageLeases copyInputs;
    private volatile org.pangrova.worker.copy.WorkerRetainedFileInput retainedFiles;
    private volatile OrdinaryFileTransport ordinaryFileTransport;
    private volatile java.util.function.Function<TaskRequest, GenerationMultipartControl> multipartControls;

    /** The same verified private deployment owns both retained windows and Native input. */
    public synchronized void installRetainedFiles(org.pangrova.worker.copy.WorkerRetainedFileInput inputs) {
        if (retainedFiles != null || !creationOwners.isEmpty() || closed) {
            throw new IllegalStateException("Cannot replace the original retained FILE deployment");
        }
        retainedFiles = java.util.Objects.requireNonNull(inputs);
    }

    /** Install only with the authenticated private Worker deployment. */
    public synchronized void installMultipartControls(
            java.util.function.Function<TaskRequest, GenerationMultipartControl> controls) {
        if (multipartControls != null || !creationOwners.isEmpty() || closed) {
            throw new IllegalStateException("Cannot replace the original multipart control transport");
        }
        multipartControls = java.util.Objects.requireNonNull(controls);
    }

    /** Resolves the Native owner for COPY-specific operations outside normal task routing. */
    public static Optional<NativeTaskExecutor> ownerOf(TaskExecutor executor) {
        TaskExecutor owner = executor instanceof CompositeTaskExecutor composite
                ? composite.nativeDelegate() : executor;
        return owner instanceof NativeTaskExecutor nativeOwner ? Optional.of(nativeOwner) : Optional.empty();
    }

    /** Supplies the governed source materializer before task admission starts. */
    public void setCopyInputs(org.pangrova.worker.copy.CopyStageLeases runtime) {
        if (!creationOwners.isEmpty()) throw new IllegalStateException("Cannot replace COPY input runtime with owners");
        if (!runtime.supportsNativeInputs()) {
            throw new IllegalArgumentException("COPY runtime cannot materialize Native inputs");
        }
        copyInputs = java.util.Objects.requireNonNull(runtime, "runtime");
    }

    /** Reports whether private COPY tasks have their real source materializer. */
    public boolean hasCopyInputs() { return copyInputs != null; }

    /**
     * Supplies the production Worker-local catalog authority before Native dataset task creation.
     */
    public void setCatalogRuntime(
            org.pangrova.worker.catalog.WorkerCatalogRuntime runtime) {
        if (!creationOwners.isEmpty()) {
            throw new IllegalStateException("Cannot replace catalogs with Native owners");
        }
        catalogRuntime = java.util.Objects.requireNonNull(runtime);
    }

    /** Install the Worker deployment's existing, qualified ordinary-file task receipt transport. */
    @org.pangrova.common.api.annotation.Internal
    public void setOrdinaryFileTransport(OrdinaryFileTransport transport) {
        if (!creationOwners.isEmpty()) {
            throw new IllegalStateException("Cannot replace custody transport with Native owners");
        }
        ordinaryFileTransport = java.util.Objects.requireNonNull(transport);
    }

    /** Creates an executor for the Native Worker-local data plane. */
    public NativeTaskExecutor() {
        this(null);
    }

    /** Creates an executor with the sole external-shuffle JNI egress. */
    public NativeTaskExecutor(ShuffleProducerSession<TaskRequest> externalShuffleEgress) {
        this.aiLifecycle = WorkerCallbackProviders.taskLifecycle(NativeTaskExecutor.class.getClassLoader());
        this.externalShuffleEgress = externalShuffleEgress;
    }

    @Override
    public long createTask(TaskRequest request) {
        ValidatedTaskSubmission admission;
        try {
            admission = new ValidatedTaskSubmission(SubmitTaskRequest.from(request));
        } catch (RuntimeException failure) {
            throw new NativeTaskCreationFailure(0, true, failure);
        }
        return createAdmittedTask(admission);
    }

    @Override
    public long createAdmittedTask(ValidatedTaskSubmission admission) {
        var request = admission.submission().taskRequest();
        var outputs = request.getOperatorBindingsList().stream()
                .filter(binding -> binding.hasOutputArtifact()).toList();
        if (outputs.stream().noneMatch(binding -> binding.getOutputArtifact().hasVerifiedMultipart())) {
            return createWithTaskControl(admission, null);
        }
        var controls = multipartControls;
        if (outputs.size() != 1 || controls == null || request.getExecutionOptions().hasWrite()
                || request.getResourceGrant().getObjectStoreReadBytes() <= 0
                || request.getResourceGrant().getObjectStoreWriteBytes() <= 0) {
            throw new NativeTaskCreationFailure(0, true,
                    new IllegalStateException("Verified multipart requires one admitted output and private transport"));
        }
        org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.requireVerifiedMultipart(
                outputs.get(0).getOutputArtifact());
        return createWithTaskControl(admission, new NativeMultipartCallbacks(controls.apply(request)));
    }

    private TaskRequest prepareLocalStorage(ValidatedTaskSubmission admission) {
        var original = admission.submission().taskRequest();
        if (!org.pangrova.worker.catalog.NativeGeneratedValuesReadQualification.containsGeneratedRead(original)) {
            return prepareOriginalLocalStorage(admission);
        }
        var prepare = java.util.Optional.ofNullable(prepareGeneratedValuesRead).orElseThrow(() ->
                new IllegalStateException("No independently qualified generated values reader"));
        return prepare.apply(original, prepareOriginalLocalStorage(admission));
    }

    private TaskRequest prepareOriginalLocalStorage(ValidatedTaskSubmission admission) {
        var request = admission.submission().taskRequest();
        var approval = admission.submission().taskApproval();
        // An authenticated PLT1 is a metadata/planning pin, not a normal Lance DATA grant.
        // There is deliberately no fallback to generic catalog runtime storage.
        if(org.pangrova.protocol.catalog.LanceQualityTaskContract.candidate(request)
                || approval.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER)){
            org.pangrova.protocol.catalog.LanceQualityTaskContract.require(request,approval);
            var selected=lanceQualityRead;
            if(selected==null)throw new SecurityException("Missing original borrowed Lance physical reader");
            return org.pangrova.worker.catalog.WorkerLanceQualityRead.prepare(admission.submission(),catalogRuntime,managedReadOwner,
                    selected.apply(admission.submission()));
        }
        if (org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.candidate(request)
                || approval.startsWith(org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.MARKER)) {
            org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.require(request, approval);
            var selected=ordinaryLanceRead;
            if(selected==null)throw new SecurityException("Protected Lance SQL requires its original Worker-bound physical reader");
            return org.pangrova.worker.catalog.WorkerOrdinaryLanceRead.prepare(admission.submission(), catalogRuntime,
                    managedReadOwner, selected.apply(admission.submission()), scalarReadQualification);
        }
        if (org.pangrova.protocol.catalog.ProtectedLanceTaskContract.candidate(request)
                || approval.startsWith(org.pangrova.protocol.catalog.ProtectedLanceTaskContract.MARKER)) {
            org.pangrova.protocol.catalog.ProtectedLanceTaskContract.require(request, approval);
            var selected=protectedLanceRead;
            if(selected==null)throw new SecurityException("Protected Lance SQL requires its original Worker-bound physical reader");
            return org.pangrova.worker.catalog.WorkerProtectedLanceRead.prepare(admission.submission(),catalogRuntime,
                    managedReadOwner,selected.apply(admission.submission()));
        }
        if (org.pangrova.protocol.catalog.MaterializationReaderTaskContract.isCandidate(request)
                != approval.startsWith(org.pangrova.protocol.rest.task.SubmitTaskRequest.MATERIALIZATION_READER_PREFIX)) {
            throw new SecurityException("Private materialization split lacks its original independent reader approval");
        }
        if (approval.startsWith(org.pangrova.protocol.rest.task.SubmitTaskRequest.MATERIALIZATION_READER_PREFIX)
                || org.pangrova.protocol.catalog.MaterializationTaskContract.isNativeApproval(approval)) {
            var verifier = materializationReadAdmission;
            if (verifier == null) throw new SecurityException("Missing original Native materialization reader");
            verifier.accept(admission.submission());
            return org.pangrova.worker.catalog.WorkerNativeStorageTasks.prepareManagedIceberg(
                    admission.submission(), catalogRuntime, managedReadOwner);
        }
        if (approval.startsWith(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER)) {
            var verifier=materializationEmptyAdmission;
            if (verifier==null) throw new SecurityException("Missing actual Native empty materialization verifier");
            verifier.accept(admission.submission());
            return org.pangrova.worker.catalog.WorkerNativeStorageTasks.prepareManagedIceberg(
                    admission.submission(),catalogRuntime,managedReadOwner);
        }
        if (org.pangrova.protocol.rest.task.SubmitTaskRequest.isIcebergRead(approval)
                || org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval)
                || approval.startsWith(org.pangrova.protocol.rest.task.SubmitTaskRequest.QUALITY_READ_PREFIX)) {
            return org.pangrova.worker.catalog.WorkerNativeStorageTasks.prepareManagedIceberg(
                    admission.submission(), catalogRuntime, managedReadOwner);
        }
        if (request.getSplitsList().stream().anyMatch(
                org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec::isCandidate)) {
            var role = java.util.Optional.ofNullable(extentRead).orElseThrow(() ->
                    new IllegalStateException("Original typed extent task lacks its signed local Worker"));
            var source = org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.requireTask(request);
            if (source.datasetUri().startsWith("oss://")) {
                return java.util.Optional.ofNullable(ossSelectedRead).orElseThrow(() ->
                        new IllegalStateException("Original typed OSS extent lacks its selected source qualification"))
                        .prepareExtent(request, catalogRuntime, role);
            }
            return org.pangrova.worker.catalog.WorkerNativeStorageTasks.prepareQualifiedExtent(
                    request, catalogRuntime, role);
        }
        if (request.getSplitsList().stream().anyMatch(
                org.pangrova.protocol.source.ExactSourceReadContract::isManagedOssParquetRead)) {
            return org.pangrova.worker.catalog.WorkerNativeStorageTasks.prepareManagedOssRead(
                    request, catalogRuntime, managedReadOwner);
        }
        if (request.getSplitsList().stream().anyMatch(split ->
                split.getFileDetail().getScanPartition().hasExternalLance())) {
            return java.util.Optional.ofNullable(externalLanceRead).orElseThrow(() ->
                    new IllegalStateException("Missing original external Lance Worker qualification"))
                    .prepare(admission, catalogRuntime);
        }
        if (request.getSplitsList().stream().anyMatch(split -> split.hasExternalPaimonRead())) {
            return java.util.Optional.ofNullable(externalPaimonRead).orElseThrow(() ->
                    new IllegalStateException("Missing original external Paimon Worker qualification"))
                    .prepare(admission, catalogRuntime);
        }
        if (request.getSplitsList().stream().anyMatch(split -> split.hasExternalIcebergRead())) {
            return java.util.Optional.ofNullable(icebergMixedRead).orElseThrow(() ->
                    new IllegalStateException("Missing original external Iceberg Worker qualification"))
                    .prepareOriginallyAdmittedExternal(admission, catalogRuntime);
        }
        if (request.getSplitsList().stream().anyMatch(
                org.pangrova.protocol.catalog.PaimonAcceptedSnapshotReadContract::needsSignedWorker)) {
            return java.util.Optional.ofNullable(paimonSnapshotHistory).orElseThrow(() ->
                    new IllegalStateException("No qualified original Paimon snapshot history READ owner"))
                    .prepare(request, catalogRuntime);
        }
        if (request.getSplitsList().stream().anyMatch(
                org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract::isCandidate)) {
            return java.util.Optional.ofNullable(ossSelectedRead).orElseThrow(() ->
                    new IllegalStateException("Original Lance OSS Dataset read is not qualified"))
                    .prepare(request, catalogRuntime);
        }
        if (request.getSplitsList().stream().anyMatch(
                org.pangrova.protocol.source.IcebergMixedReadContract::hasPositions)) {
            return java.util.Optional.ofNullable(icebergMixedRead).orElseThrow(() ->
                    new IllegalStateException("No independently qualified original Iceberg mixed READ owner"))
                    .prepare(request, catalogRuntime);
        }
        if (org.pangrova.protocol.source.IcebergEqualityReadContract.containsCandidate(request)) {
            return java.util.Optional.ofNullable(icebergEqualityRead).orElseThrow(() ->
                    new IllegalStateException("No independently qualified original Iceberg equality READ owner"))
                    .prepare(request, catalogRuntime);
        }
        if (org.pangrova.protocol.catalog.PaimonOssLogicalReadContract.containsCandidate(request)) {
            var owner=java.util.Optional.ofNullable(paimonOssLogicalRead).orElseThrow(() ->
                    new IllegalStateException("No qualified original Paimon OSS logical task owner"));
            return request.getTaskKind()==org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE
                    ?owner.prepareFixedMutation(admission.submission(),catalogRuntime):owner.prepare(request,catalogRuntime);
        }
        if (GeneratedInputWitnessReadContract.directLeaf(request.getSubstraitPlan()).isPresent()) {
            return java.util.Optional.ofNullable(generatedInputWitness).orElseThrow(() ->
                    new IllegalStateException("No independently qualified original generated input witness READ owner"))
                    .prepare(request);
        }
        if (org.pangrova.protocol.catalog.RetainedBlobReadContract.directLeaf(request).isPresent()) {
            var qualified=java.util.Optional.ofNullable(retainedBlobResult).orElseThrow(() ->
                    new IllegalStateException("No independently qualified original retained Blob result owner"));
            if(org.pangrova.protocol.catalog.DatasetBlobFlightTask.candidate(request))
                return qualified.prepareFlight(request,approval,catalogRuntime);
            return qualified.prepare(request,catalogRuntime);
        }
        if (org.pangrova.worker.catalog.NativeRealtimeHistoryReadTaskQualification.containsHistory(request)) {
            return java.util.Optional.ofNullable(historyReadQualification).orElseThrow(() ->
                    new IllegalStateException("No qualified original retained event READ task owner"))
                    .prepare(request, catalogRuntime);
        }
        if (org.pangrova.worker.catalog.NativeOfficialReadTaskQualification.containsOfficial(request)) {
            return java.util.Optional.ofNullable(officialReadQualification).orElseThrow(() ->
                    new IllegalStateException("No qualified original official ranked READ task owner"))
                    .prepare(request, catalogRuntime);
        }
        if (org.pangrova.worker.catalog.NativeScalarReadTaskQualification.containsScalar(request)) {
            return java.util.Optional.ofNullable(scalarReadQualification).orElseThrow(() ->
                    new IllegalStateException("No qualified original scalar READ task owner"))
                    .prepare(request, catalogRuntime);
        }
        if (org.pangrova.worker.catalog.NativeIndexReadQualification.containsIndexRead(request)) {
            return java.util.Optional.ofNullable(prepareNativeIndexRead).orElseThrow(() ->
                    new IllegalStateException("No independently qualified Native index reader"))
                    .apply(request, catalogRuntime);
        }
        if (org.pangrova.worker.catalog.NativeGeneratedValueWriteQualification.containsVersionedWrite(request)) {
            return java.util.Optional.ofNullable(generatedValueWrite).orElseThrow(() ->
                    new IllegalStateException("No independently qualified generated value writer"))
                    .prepare(request, catalogRuntime);
        }
        if (org.pangrova.worker.catalog.NativeIndexWriteQualification.containsIndexWrite(request)) {
            return java.util.Optional.ofNullable(nativeIndexWrite).orElseThrow(() ->
                    new IllegalStateException("No independently qualified Native index writer"))
                    .prepare(request, catalogRuntime);
        }
        return org.pangrova.worker.catalog.WorkerNativeStorageTasks.prepare(request, catalogRuntime);
    }

    private long createWithTaskControl(ValidatedTaskSubmission admission, NativeMultipartCallbacks multipartCallbacks) {
        var envelope = admission.submission();
        var request = envelope.taskRequest();
        boolean hasCopyInput = envelope.copySourceRead() != null;
        if (hasCopyInput && copyInputs == null) {
            throw new NativeTaskCreationFailure(0, true,
                    new IllegalStateException("COPY input runtime and private source ticket are required"));
        }
        var owner = prepareCreation(request);
        try {
            var local = prepareLocalStorage(admission);
            if (request.getExecutionOptions().getWrite().getOutputBinding().getLance()
                    .getOriginalInputAllocation().hasRetainedFile()) {
                var installed = retainedFiles;
                if (hasCopyInput || installed == null) {
                    throw new IllegalStateException("Missing exclusive qualified retained FILE source");
                }
                owner.copyReadBudget = new org.pangrova.worker.copy.CopyTaskReadBudget(
                        request.getResourceGrant().getObjectStoreReadBytes());
                var input = installed.prepare(admission, owner.copyReadBudget, file -> owner.copyInput = file);
                local = local.toBuilder().setWorkerLocalRetainedFile(input).build();
            } else if (hasCopyInput) {
                owner.copyReadBudget = new org.pangrova.worker.copy.CopyTaskReadBudget(
                        request.getResourceGrant().getObjectStoreReadBytes());
                var input = org.pangrova.worker.copy.CopyNativeTaskInput.prepare(envelope, copyInputs,
                        new org.pangrova.worker.copy.CopyMaterialization(owner.copyReadBudget,
                                file -> owner.copyInput = file));
                local = local.toBuilder().setWorkerLocalCopyInput(input).build();
            }
            prepareExternalShuffle(owner);
            if (aiLifecycle != AiTaskLifecycle.NONE) {
                aiLifecycle.registerTask(admission.callbackContext(), request.getOperatorBindingsList());
                owner.aiRegistered = true;
            }
            var trace = request.getTraceContext();
            byte[] localBytes = local.toByteArray();
            var lance = request.getExecutionOptions().getWrite().getOutputBinding().getLance();
            if (lance.hasOrdinaryFile()) {
                var fileReporter = ordinaryFileTransport;
                if (multipartCallbacks != null || fileReporter == null) {
                    throw new IllegalStateException("Original ordinary file control is unavailable");
                }
                var storage = local.getWorkerLocalStorageBindingsList().stream()
                        .filter(candidate -> candidate.getCatalog().equals(lance.getCatalog())
                                && (candidate.hasS3() || candidate.hasOrdinaryOssWritePolicy()))
                        .reduce((first, second) -> {
                            throw new IllegalStateException("Ambiguous original ordinary file storage policy");
                        }).orElseThrow(() -> new IllegalStateException("Original ordinary file lease is unavailable"));
                var callbacks = new org.pangrova.worker.jni.NativeOrdinaryFileCallbacks(
                        admission, org.pangrova.worker.catalog.WorkerStorageRevisionScope.ordinaryScope(
                                lance.getDatasetUri(), storage), fileReporter);
                owner.enteredNative = true;
                owner.handle = NativeRuntime.nativeCreateTaskExecutorWithOrdinaryFileControl(
                        localBytes, trace.getTraceId(), trace.getSpanId(), callbacks);
            } else {
                owner.enteredNative = true;
                owner.handle = multipartCallbacks == null
                        ? NativeRuntime.nativeCreateTaskExecutorWithTraceContext(
                                localBytes, trace.getTraceId(), trace.getSpanId())
                        : NativeRuntime.nativeCreateTaskExecutorWithMultipartControl(
                                localBytes, trace.getTraceId(), trace.getSpanId(), multipartCallbacks);
            }
            if (owner.handle <= 0) {
                throw new IllegalStateException("JNI creation returned no positive actual handle");
            }
            creationOwners.publish(owner);
            return owner.handle;
        } catch (Throwable failure) {
            throw reconcileCreationFailure(owner, failure).withWorkerObjectReadBytes(
                    owner.copyReadBudget == null ? 0 : owner.copyReadBudget.requestedBytes());
        } finally {
            owner.constructionExit.complete(null);
        }
    }

    private NativeTaskCreationFailure reconcileCreationFailure(
            NativeCreationOwners.Owner owner, Throwable failure) {
        if (owner.enteredNative && owner.handle == 0) {
            try {
                recoverCreation(owner);
            } catch (Throwable recovery) {
                failure.addSuppressed(recovery);
                return new NativeTaskCreationFailure(owner.handle, failure);
            }
        }
        if (owner.handle > 0) {
            return new NativeTaskCreationFailure(owner.handle, failure);
        }
        if (!owner.enteredNative || owner.nativeClosedWithoutOwner) {
            return creationOwners.rollbackWithoutNativeOwner(owner, externalShuffleEgress, failure);
        }
        return new NativeTaskCreationFailure(0, failure);
    }

    private void recoverCreation(NativeCreationOwners.Owner owner) {
        var lease = globalOperations.enter();
        try {
            NativeCreationRecovery.recover(owner);
            if (owner.handle > 0) {
                creationOwners.publish(owner);
            }
        } finally {
            lease.close();
        }
    }

    private NativeCreationOwners.Owner prepareCreation(
            org.pangrova.protocol.v2.TaskRequest request) {
        lifecycleLock.writeLock().lock();
        try {
            if (closed) {
                throw NativeTaskCreationFailure.closedExecutor(
                        creationOwners.ownsAttempt(request.getAttempt()));
            }
            return prepareOpenCreation(request);
        } finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    private NativeCreationOwners.Owner prepareOpenCreation(
            org.pangrova.protocol.v2.TaskRequest request) {
        try {
            taskIdentity(request);
            return creationOwners.prepare(request, aiLifecycle);
        } catch (Throwable failure) {
            // No Native/callback operation has run in this local admission
            // section. A pre-existing exact owner must nevertheless be retained.
            throw new NativeTaskCreationFailure(
                    0, !creationOwners.ownsAttempt(request.getAttempt()), failure);
        }
    }

    /** Admits an actual operation; the returned lease must span its entire JNI lifetime. */
    NativeOperationLifetime.Lease acquireHandleLease(long executorHandle) {
        lifecycleLock.readLock().lock();
        try {
            if (closed) {
                throw new IllegalStateException(
                        "Handle " + executorHandle + " is not tracked: executor is closed");
            }
            if (executorHandle == 0) {
                return globalOperations.enter();
            }
            var owner = creationOwners.forHandle(executorHandle);
            if (owner == null || !creationOwners.contains(owner)) {
                throw new NativeOperationRetiredException("Handle " + executorHandle + " is not tracked");
            }
            return owner.operations.enter();
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    @Override
    public void startTask(long executorHandle) {
        startTask(executorHandle, null);
    }

    @Override
    public void startResultTask(long executorHandle, Runnable onReady) {
        startTask(executorHandle, java.util.Objects.requireNonNull(onReady, "onReady"));
    }

    private void startTask(long executorHandle, Runnable onReady) {
        var lease = acquireHandleLease(executorHandle);
        try {
            String traceId =
                    creationOwners.forHandle(executorHandle).request.getTraceContext().getTraceId();
            NativeRuntime.nativeStartTaskWithTrace(executorHandle, traceId, onReady);
        } finally {
            lease.close();
        }
    }

    /** Joins Native before removing the handle; failed cleanup remains retryable. */
    @Override
    public java.util.Optional<byte[]> releaseTask(long executorHandle) {
        var owner = creationOwners.forHandle(executorHandle);
        if (owner == null) {
            return java.util.Optional.empty();
        }
        owner.awaitConstructionExit();
        try (var claim = owner.operations.claim(true)) {
            claim.awaitReaders();
            return releaseOwner(owner);
        }
    }

    private java.util.Optional<byte[]> releaseOwner(NativeCreationOwners.Owner owner) {
        if (!creationOwners.contains(owner)) {
            return java.util.Optional.empty();
        }
        revokeAiTask(owner.handle);
        byte[] nativeReport = owner.releaseReceipt;
        if (nativeReport == null) {
            nativeReport = NativeRuntime.nativeReleaseExecutor(owner.handle);
            owner.releaseReceipt = nativeReport;
        }
        byte[] finalReport = finalReleaseReport(owner.handle, nativeReport);
        NativeCreationOwners.cleanupCallbacks(owner, externalShuffleEgress);
        creationOwners.remove(owner);
        return java.util.Optional.of(finalReport);
    }

    private byte[] finalReleaseReport(long executorHandle, byte[] encoded) {
        var report = parseNativeTaskReport(encoded);
        TaskIdentity identity = requireTaskIdentity(executorHandle, report.getAttempt());
        if (report.getReportOrigin()
                        != org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                || report.getExecutionDrainState()
                        != org.pangrova.protocol.v2.ExecutionDrainState
                                .EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                || (report.getState() != org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED
                        && report.getState() != org.pangrova.protocol.v2.TaskState.TASK_STATE_FAILED
                        && report.getState()
                                != org.pangrova.protocol.v2.TaskState.TASK_STATE_CANCELLED)) {
            throw new NativeRuntimeException(
                    org.pangrova.common.enums.PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Joined Native release returned a nonterminal or non-Native task report");
        }
        return mergeCopyReads(executorHandle, mergeProviderResources(
                        report,
                        aiLifecycle.usage(identity.tenantId(), identity.attempt())))
                .toByteArray();
    }

    @Override
    public void cancelTask(long executorHandle) {
        var lease = acquireHandleLease(executorHandle);
        try {
            revokeAiTask(executorHandle);
            NativeRuntime.nativeCancelTask(executorHandle);
        } finally {
            lease.close();
        }
    }

    /** Reads the native lifecycle state. A failed task fetches its original error details. */
    @Override
    public boolean isFinished(long executorHandle) {
        return awaitFinished(executorHandle, 0);
    }

    @Override
    public boolean awaitFinished(long executorHandle, int waitMillis) {
        var lease = acquireHandleLease(executorHandle);
        try {
            var state = requireNativeTaskState(NativeRuntime.nativeReadTaskState(executorHandle, waitMillis));
            if (state == TaskState.TASK_STATE_FAILED) {
                throw nativeTaskFailure(NativeRuntime.nativeGetTaskStatus(executorHandle));
            }
            return state == TaskState.TASK_STATE_FINISHED || state == TaskState.TASK_STATE_CANCELLED;
        } finally {
            lease.close();
        }
    }

    @Override
    public byte[] getTaskStatus(long executorHandle) {
        var lease = acquireHandleLease(executorHandle);
        try {
            byte[] status = NativeRuntime.nativeGetTaskStatus(executorHandle);
            if (status == null || status.length == 0) {
                return new byte[0];
            }
            var report = parseNativeTaskReport(status);
            var attempt = report.getAttempt();
            TaskIdentity identity = requireTaskIdentity(executorHandle, attempt);
            return mergeCopyReads(executorHandle, mergeProviderResources(
                            report,
                            aiLifecycle.usage(
                                    identity.tenantId(), identity.attempt())))
                    .toByteArray();
        } finally {
            lease.close();
        }
    }

    @Override
    public byte[] getTaskStats(long executorHandle) {
        var lease = acquireHandleLease(executorHandle);
        try {
            byte[] stats = NativeRuntime.nativeGetTaskStats(executorHandle);
            return stats == null ? new byte[0] : stats;
        } finally {
            lease.close();
        }
    }

    static TaskState requireNativeTaskState(int stateValue) {
        var state = TaskState.forNumber(stateValue);
        if (state == null || state == TaskState.TASK_STATE_UNSPECIFIED) {
            throw new NativeRuntimeException(
                    org.pangrova.common.enums.PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Native returned an invalid task state: " + stateValue);
        }
        return state;
    }

    static NativeRuntimeException nativeTaskFailure(byte[] statusBytes) {
        if (statusBytes == null || statusBytes.length == 0) {
            throw new NativeRuntimeException(
                    org.pangrova.common.enums.PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Native returned an empty v2 TaskReport");
        }
        TaskReport status = parseNativeTaskReport(statusBytes);
        if (status.getState() != TaskState.TASK_STATE_FAILED) {
            throw new NativeRuntimeException(
                    org.pangrova.common.enums.PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Native failure report has unexpected task state: " + status.getStateValue());
        }
        String message =
                status.hasError() && !status.getError().getMessage().isBlank()
                        ? status.getError().getMessage()
                        : "Native task failed";
        return new NativeRuntimeException(
                org.pangrova.common.enums.PangrovaErrorCode.NATIVE_JNI_EXCEPTION, message);
    }

    private static TaskReport parseNativeTaskReport(byte[] statusBytes) {
        try {
            return TaskReport.parseFrom(statusBytes);
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new NativeRuntimeException(
                    org.pangrova.common.enums.PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Native returned malformed v2 TaskReport",
                    failure);
        }
    }

    private void revokeAiTask(long executorHandle) {
        var owner = creationOwners.forHandle(executorHandle);
        if (owner != null && owner.aiRegistered) {
            aiLifecycle.cancelTask(
                    owner.request.getSecurity().getTenantId(), owner.request.getAttempt());
        }
    }

    private static TaskIdentity taskIdentity(org.pangrova.protocol.v2.TaskRequest request) {
        if (!request.hasAttempt()) {
            throw new NativeRuntimeException(
                    org.pangrova.common.enums.PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "TaskRequest has no attempt identity");
        }
        var attempt = request.getAttempt();
        return new TaskIdentity(request.getSecurity().getTenantId(), attempt);
    }

    private void prepareExternalShuffle(NativeCreationOwners.Owner owner) {
        var request = owner.request;
        boolean hasBinding =
                request.hasExecutionOptions()
                        && request.getExecutionOptions().hasShuffle()
                        && request.getExecutionOptions().getShuffle().hasExecutionBinding();
        if (!hasBinding) {
            return;
        }
        if (externalShuffleEgress == null) {
            throw new NativeRuntimeException(
                    org.pangrova.common.enums.PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "TaskRequest requires external shuffle but this Worker uses Native shuffle");
        }
        // Installation can publish a retained candidate before failing its
        // actual drain. This flag is a cleanup obligation, not a success claim.
        owner.externalRegistered = true;
        externalShuffleEgress.installTask(request);
    }

    private TaskIdentity requireTaskIdentity(
            long executorHandle, org.pangrova.protocol.v2.TaskAttemptId attempt) {
        var owner = creationOwners.forHandle(executorHandle);
        TaskIdentity expected = owner == null ? null : taskIdentity(owner.request);
        if (expected == null || !expected.attempt().equals(attempt)) {
            throw new NativeRuntimeException(
                    org.pangrova.common.enums.PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Native task status identity differs from its request");
        }
        return expected;
    }

    private static org.pangrova.protocol.v2.TaskReport mergeProviderResources(
            org.pangrova.protocol.v2.TaskReport report,
            org.pangrova.protocol.v2.ResourceUsage actual) {
        var nativeUsage = report.getUsage();
        if (nativeUsage.getProviderItems() != 0
                || nativeUsage.getProviderAttempts() != 0
                || nativeUsage.getProviderRequestBytes() != 0
                || nativeUsage.getProviderResponseBytes() != 0
                || nativeUsage.getObservedProviderResponseBytes() != 0) {
            throw new NativeRuntimeException(
                    org.pangrova.common.enums.PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Native reported provider resources owned by the Worker transport");
        }
        return report.toBuilder()
                .setUsage(
                        nativeUsage.toBuilder()
                                .setProviderItems(actual.getProviderItems())
                                .setProviderAttempts(actual.getProviderAttempts())
                                .setProviderRequestBytes(actual.getProviderRequestBytes())
                                .setProviderResponseBytes(actual.getProviderResponseBytes())
                                .setObservedProviderResponseBytes(
                                        actual.getObservedProviderResponseBytes())
                                .setMediaBytes(
                                        Math.addExact(
                                                nativeUsage.getMediaBytes(),
                                                actual.getMediaBytes())))
                .build();
    }

    private org.pangrova.protocol.v2.TaskReport mergeCopyReads(
            long handle, org.pangrova.protocol.v2.TaskReport report) {
        var owner = creationOwners.forHandle(handle);
        if (owner == null || owner.copyReadBudget == null) return report;
        long reads = Math.addExact(report.getUsage().getObjectStoreReadBytes(), owner.copyReadBudget.requestedBytes());
        if (reads > owner.request.getResourceGrant().getObjectStoreReadBytes()) {
            throw new IllegalStateException("COPY combined read usage exceeded the admitted task grant");
        }
        var usage = report.getUsage().toBuilder().setObjectStoreReadBytes(reads);
        if (owner.request.getExecutionOptions().getWrite().getOutputBinding().getLance()
                .getOriginalInputAllocation().hasRetainedFile()) {
            long spill = Math.addExact(usage.getSpillBytes(), owner.copyReadBudget.requestedBytes());
            if (spill > owner.request.getResourceGrant().getSpillBytes()) {
                throw new IllegalStateException("Retained FILE exceeded the admitted task spill grant");
            }
            usage.setSpillBytes(spill);
        }
        return report.toBuilder().setUsage(usage).build();
    }

    /** Registers one signal for the exact finished Native result owner. */
    public void watchResultDrain(long executorHandle, Runnable callback) {
        var lease = acquireHandleLease(executorHandle);
        try {
            NativeRuntime.nativeWatchResultDrain(executorHandle, callback);
        } finally {
            lease.close();
        }
    }

    @Override
    public byte[] executeCommand(long executorHandle, byte[] commandProto) {
        requireCommandHandle(executorHandle);
        org.pangrova.protocol.v2.RuntimeCommand command;
        try {
            command = org.pangrova.protocol.v2.RuntimeCommand.parseFrom(commandProto);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed canonical runtime command", malformed);
        }
        var lease = executorHandle != 0 && isRetirementCleanup(command.getCommandType())
                ? acquireCleanupLease(executorHandle) : acquireHandleLease(executorHandle);
        try {
            if (executorHandle == 0) {
                if (command.getCommandType()
                        == org.pangrova.protocol.v2.RuntimeCommandType
                                .RUNTIME_COMMAND_TYPE_RECOVER_EXECUTOR_CREATION) {
                    return NativeCreationRecovery.recoverTracked(
                            creationOwners, externalShuffleEgress, command);
                }
            }
            return NativeRuntime.nativeCommand(executorHandle, commandProto);
        } finally {
            lease.close();
        }
    }

    @Override
    public byte[] pushExchangeChunk(long executorHandle, byte[] metadata, byte[] data) {
        var lease = acquireHandleLease(executorHandle);
        try {
            return NativeRuntime.nativePushExchangeChunk(executorHandle, metadata, data);
        } finally {
            lease.close();
        }
    }

    /** Validates presence before decoding; the later actual lease still serializes every JNI operation. */
    private void requireCommandHandle(long handle) {
        lifecycleLock.readLock().lock();
        try {
            if (closed) {
                throw new IllegalStateException("Handle " + handle + " is not tracked: executor is closed");
            }
            if (handle != 0) {
                var owner = creationOwners.forHandle(handle);
                if (owner == null || !creationOwners.contains(owner)) {
                    throw new IllegalStateException("Handle " + handle + " is not tracked");
                }
            }
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    private static boolean isRetirementCleanup(org.pangrova.protocol.v2.RuntimeCommandType type) {
        return type == org.pangrova.protocol.v2.RuntimeCommandType.RUNTIME_COMMAND_TYPE_GET_RESOURCE_DRAIN_EVIDENCE
                || type == org.pangrova.protocol.v2.RuntimeCommandType.RUNTIME_COMMAND_TYPE_STOP_SHUFFLE_SERVER;
    }

    private NativeOperationLifetime.Lease acquireCleanupLease(long handle) {
        while (true) {
            NativeCreationOwners.Owner owner;
            lifecycleLock.readLock().lock();
            try {
                if (closed) throw new IllegalStateException("Native executor is closed during cleanup observation");
                owner = creationOwners.forHandle(handle);
                if (owner == null || !creationOwners.contains(owner) || owner.releaseReceipt != null) {
                    throw new IllegalStateException("Native handle has retired its physical command owner: " + handle);
                }
                var lease = owner.operations.tryEnterCleanup();
                if (lease != null) return lease;
            } finally {
                lifecycleLock.readLock().unlock();
            }
            // Never wait for actual JNI exit while holding the lifecycle lock.
            owner.operations.awaitCleanupExit();
        }
    }

    /** Joins all handles; failed cleanup throws and remains tracked for retry. */
    @Override
    public void close() {
        lifecycleLock.writeLock().lock();
        try {
            closed = true;
        } finally {
            lifecycleLock.writeLock().unlock();
        }
        NativeRuntimeException failure = null;
        for (var owner : creationOwners.snapshot()) {
            try {
                closeCreationOwner(owner);
            } catch (Throwable e) {
                LOG.error("event=close_release_failed executorHandle={}", owner.handle, e);
                if (failure == null) {
                    failure =
                            new NativeRuntimeException(
                                    org.pangrova.common.enums.PangrovaErrorCode
                                            .NATIVE_JNI_EXCEPTION,
                                    "Native executor cleanup did not complete; tracked handles require retry",
                                    e);
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (creationOwners.isEmpty()) {
            globalOperations.sealAndAwait();
            if (externalShuffleEgress != null) {
                externalShuffleEgress.close();
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void closeCreationOwner(NativeCreationOwners.Owner owner) {
        owner.awaitConstructionExit();
        try (var claim = owner.operations.claim(true)) {
            claim.awaitReaders();
            if (!creationOwners.contains(owner)) {
                return;
            }
            if (owner.enteredNative && owner.handle == 0 && !owner.nativeClosedWithoutOwner) {
                recoverCreation(owner);
            }
            if (owner.handle > 0) {
                releaseOwner(owner);
            } else if (!owner.enteredNative || owner.nativeClosedWithoutOwner) {
                NativeCreationOwners.cleanupCallbacks(owner, externalShuffleEgress);
                creationOwners.remove(owner);
            } else {
                throw new IllegalStateException(
                        "JNI creation returned no resolvable owner for exact attempt "
                                + owner.request.getAttempt().getTaskId());
            }
        }
    }

    private record TaskIdentity(String tenantId, org.pangrova.protocol.v2.TaskAttemptId attempt) {}
}
