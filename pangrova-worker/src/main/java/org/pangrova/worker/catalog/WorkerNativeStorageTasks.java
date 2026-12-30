package org.pangrova.worker.catalog;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;

import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TrainingReadDetail;
import org.pangrova.protocol.v2.TabularOutputCohort;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.PhysicalProjection;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.catalog.IcebergReadTaskContract;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotReadContract;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import java.util.LinkedHashMap;
import java.util.Optional;

/** Copies locally resolved catalog credentials only into the immediate Worker -> JNI payload. */
public final class WorkerNativeStorageTasks {
    private WorkerNativeStorageTasks() {}

    /** Authenticates every Native source/output deployment before enriching its local JNI payload. */
    public static TaskRequest prepare(TaskRequest request, WorkerCatalogRuntime catalogs) {
        return prepare(request, catalogs, Optional.empty());
    }

    /** Same registered S3 catalog lease, but only for the locally signed exact typed ordinary source. */
    @org.pangrova.common.api.annotation.Internal
    public static TaskRequest prepareQualifiedExtent(TaskRequest request, WorkerCatalogRuntime catalogs,
            NativeRetainedBlobResultQualification.ExtentEnrollment role) {
        CanonicalTaskRequests.validateForAdmission(request);
        var source = org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.requireTask(request);
        var partition = request.getSplits(0).getFileDetail().getScanPartition();
        role.requireSource(partition.getAcceptedSnapshot(), partition.getExactReadReceipts().getExtentRoleSha256());
        if (catalogs == null || !source.datasetUri().startsWith("s3://")) {
            throw new IllegalStateException("Original typed extent S3 catalog route is unavailable");
        }
        try (var lease = catalogs.leaseControl(request.getSplits(0).getCatalog(), request.getSecurity(),
                Optional.empty())) {
            if (!lease.storageBinding().hasS3() || lease.storageBinding().hasOss()) {
                throw new SecurityException("Original extent differs from its actual S3 route");
            }
            for (var split : request.getSplitsList()) {
                var original = split.getFileDetail().getScanPartition();
                var selected = org.pangrova.protocol.catalog.NativeLanceExtentPartitionCodec.requireSelected(original);
                WorkerStorageRevisionScope.requireSourceSnapshot(
                        original.getAcceptedSnapshot(), lease.storageBinding());
                lease.requireDatasetLocation(source.datasetUri());
                lease.requireDatasetLocation(selected.manifest().uri());
                selected.objects().forEach(object -> lease.requireDatasetLocation(object.uri()));
            }
            return request.toBuilder().addWorkerLocalStorageBindings(lease.storageBinding()).build();
        }
    }

    static void requireCurrent(TaskRequest task,
            org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner owner) {
        var attempt = task.getAttempt();
        if (!owner.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || task.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Managed read lost its original Worker or deadline");
        }
        owner.verifyCurrentOwner(attempt);
    }

    /** A verified managed scan needs the selected storage declaration, never a mutable SDK catalog. */
    @org.pangrova.common.api.annotation.Internal
    public static TaskRequest prepareManagedIceberg(SubmitTaskRequest submission,
            WorkerCatalogRuntime catalogs,
            org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner owner) {
        if (catalogs == null || owner == null || submission.copySourceRead() != null) {
            throw new IllegalStateException("Missing managed Iceberg read owner");
        }
        var request = submission.taskRequest();
        var materialization = org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(submission.taskApproval());
        if (submission.taskApproval().startsWith(SubmitTaskRequest.MATERIALIZATION_READER_PREFIX)) {
            org.pangrova.protocol.catalog.MaterializationReaderTaskContract.require(request, submission.taskApproval());
        } else if (!materialization && submission.taskApproval().startsWith(SubmitTaskRequest.QUALITY_READ_PREFIX)) {
            IcebergReadTaskContract.requireQuality(request, submission.taskApproval());
        } else if (!materialization) {
            IcebergReadTaskContract.require(request, submission.taskApproval());
        }
        requireCurrent(request, owner);
        if (submission.taskApproval().startsWith(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER)) {
            // No source split, path, or scan grant. The independently verified
            // original empty proof binds the same pre-enrolled sink marker.
            var writer=catalogs.resolve(request.getAttempt().getTaskId());
            var marker=writer.materialization().orElseThrow(()->new SecurityException("Missing original empty output"));
            MaterializationReadMarker.require(submission,marker);
            var deployment=request.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog();
            try(var lease=catalogs.leaseControl(deployment,request.getSecurity(),java.util.Optional.empty())){
                var binding=lease.storageBinding().toBuilder().setQualifiedMaterializationRead(marker).build();
                requireCurrent(request,owner);
                return request.toBuilder().addWorkerLocalStorageBindings(binding).build();
            }
        }
        var split = request.getSplits(0);
        try (var lease = catalogs.leaseManagedIceberg(split, request.getSecurity().getTenantId())) {
            requireSplitLocations(request, split.getCatalog(), lease, null);
            var binding = lease.storageBinding();
            if (materialization) {
                var writer = catalogs.resolve(request.getAttempt().getTaskId());
                var marker = writer.materialization().orElseThrow(() ->
                        new SecurityException("Materialization requires its own bound output"));
                MaterializationReadMarker.require(submission, marker);
                binding = binding.toBuilder().setQualifiedMaterializationRead(marker).build();
            }
            requireCurrent(request, owner);
            return request.toBuilder().addWorkerLocalStorageBindings(binding).build();
        }
    }

    /** Only the registered Worker may project its one local read grant for the original task. */
    @org.pangrova.common.api.annotation.Internal
    public static TaskRequest prepareManagedOssRead(TaskRequest request, WorkerCatalogRuntime catalogs,
            org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner owner) {
        if (catalogs == null || owner == null) throw new IllegalStateException("No managed OSS read owner");
        boolean typed = request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT;
        if (request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_BUILD) {
            catalogs.requireIcebergOssGeneratedSource().requireLocalOutput(request);
        }
        if (typed) {
            if (catalogs.typedOssTarget().filter(TypedOssTargetRole::icebergOssSource).isEmpty()) {
                throw new SecurityException("Typed Iceberg OSS export lacks its signed provider-pair Worker");
            }
            if (request.getOperatorBindingsCount() > 1) {
                catalogs.requireIcebergOssGeneratedSource().requireLocalInputs(request);
            } else {
                CanonicalTaskRequests.requireTypedManagedOssExport(request);
            }
        }
        requireCurrent(request, owner);
        try (var lease = catalogs.leaseManagedOssRead(request)) {
            var storage = lease.storageBinding();
            ManagedOssParquetRead.requireExclusiveRole(storage);
            requireSplitLocations(request, storage.getCatalog(), lease, null);
            requireCurrent(request, owner);
            if (typed) {
                var composed = prepare(request, catalogs, Optional.empty(), Optional.of(storage));
                requireCurrent(request, owner);
                return composed;
            }
            return request.toBuilder().addWorkerLocalStorageBindings(storage).build();
        }
    }

    /** The authenticated index writer supplies its one already validated private output binding. */
    static TaskRequest prepare(TaskRequest request, WorkerCatalogRuntime catalogs,
            Optional<org.pangrova.protocol.v2.ObjectStoreExecutionBinding> originalArtifactOutput) {
        return prepare(request, catalogs, originalArtifactOutput, Optional.empty());
    }

    private static TaskRequest prepare(TaskRequest request, WorkerCatalogRuntime catalogs,
            Optional<ObjectStoreExecutionBinding> originalArtifactOutput,
            Optional<ObjectStoreExecutionBinding> managedOssSource) {
        requireOrdinaryReaders(request, managedOssSource.isPresent());
        if (request.getWorkerLocalStorageBindingsCount() != 0 || request.hasWorkerLocalCopyInput()
                || request.hasWorkerLocalRetainedFile()) {
            throw new SecurityException("Network TaskRequest must not contain Worker-local storage settings");
        }
        if (OriginalOssBlobInputTaskLease.isOriginal(request)) {
            if (catalogs == null) throw new IllegalStateException("No original OSS Blob input admission");
            return catalogs.prepareOriginalOssBlobInput(request);
        }
        if (request.getExecutionOptions().getWrite().getOutputBinding().getLance().hasOrdinaryFile()) {
            if (catalogs == null) throw new IllegalStateException("No original CREATE admission");
            return catalogs.prepareOrdinaryFile(request);
        }
        CanonicalTaskRequests.requireTaskReadersSupported(request);
        boolean privateQualification = catalogs != null && catalogs.trainingArtifactQualification();
        var typedRole = catalogs == null ? Optional.<TypedOssTargetRole>empty() : catalogs.typedOssTarget();
        var trainingRead = directTrainingRead(request, privateQualification || typedRole.isPresent());
        boolean qualification = privateQualification || typedRole.filter(role -> role.permits(request, trainingRead))
                .isPresent();
        var candidates = qualifiedArtifactBindings(request, trainingRead, qualification, originalArtifactOutput);
        var bindings = connectorBindings(request);
        managedOssSource.ifPresent(source -> {
            if (bindings.remove(source.getCatalog()) == null) {
                throw new SecurityException("Original OSS source differs from its composed task");
            }
        });
        var connectorCatalogs = java.util.Set.copyOf(bindings.keySet());
        var localArtifacts = new LinkedHashMap<CatalogExecutionBinding, ArtifactStorageAuthority>();
        for (var operator : request.getOperatorBindingsList()) {
            var artifact = operator.getOutputArtifact();
            if (org.pangrova.protocol.storage.GeneratedValueOutputStorageContract.requiresVersionedOutput(artifact)
                    && !isIndependentArtifactOutput(artifact, originalArtifactOutput)) {
                throw new SecurityException("Remote generated output needs its own independently qualified Worker");
            }
            if (artifact.hasStorageAuthority() && !isIndependentArtifactOutput(artifact, originalArtifactOutput)) {
                addArtifactBinding(artifact.getStorageAuthority(), qualification, bindings, localArtifacts);
            }
        }
        trainingRead.filter(TrainingReadDetail::hasStorageAuthority).ifPresent(read ->
                addArtifactBinding(read.getStorageAuthority(), qualification, bindings, localArtifacts));
        localArtifacts.keySet().removeAll(connectorCatalogs);
        if (bindings.isEmpty() && originalArtifactOutput.isEmpty() && managedOssSource.isEmpty()) return request;
        if (catalogs == null) throw new IllegalStateException("Native dataset task requires Worker catalog runtime");
        var local = request.toBuilder();
        managedOssSource.ifPresent(local::addWorkerLocalStorageBindings);
        boolean retainedExport = request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                || request.getTaskKind() == TaskKind.TASK_KIND_SHUFFLE_WRITE;
        PhysicalProjection projection = request.getSplitsList().stream().anyMatch(split -> {
            if (!split.hasFileDetail() || !split.getFileDetail().hasScanPartition()) return false;
            var partition = split.getFileDetail().getScanPartition();
            return partition.hasExactReadReceipts() || (retainedExport && partition.hasAcceptedSnapshot()
                    && !partition.getAcceptedSnapshot().getExactRevisionScopeSha256().isEmpty());
        }) ? selectedProjection(request) : null;
        for (var entry : bindings.entrySet()) {
            var candidate = candidates.get(entry.getKey());
            var localArtifact = localArtifacts.get(entry.getKey());
            CatalogControlLease lease;
            if (candidate != null) {
                lease = catalogs.leaseQualifiedTrainingArtifact(candidate, request.getSecurity());
            } else if (localArtifact != null) {
                lease = catalogs.leaseLocalArtifact(localArtifact, request.getSecurity());
            } else {
                lease = catalogs.leaseControl(entry.getKey(), request.getSecurity(), entry.getValue());
            }
            try (lease) {
                requireLocations(request, trainingRead, entry.getKey(), lease, qualification, projection);
                local.addWorkerLocalStorageBindings(lease.storageBinding());
            }
        }
        originalArtifactOutput.ifPresent(output -> {
            if (bindings.containsKey(output.getCatalog())) {
                throw new IllegalArgumentException("Private artifact output cannot also authorize its source catalog");
            }
            local.addWorkerLocalStorageBindings(output);
        });
        return local.build();
    }

    private static boolean isIndependentArtifactOutput(org.pangrova.protocol.v2.ArtifactWriteBinding artifact,
            Optional<org.pangrova.protocol.v2.ObjectStoreExecutionBinding> output) {
        boolean generated = org.pangrova.protocol.storage.GeneratedValueOutputStorageContract
                .requiresVersionedOutput(artifact);
        boolean index = artifact.getArtifactType().equals("TEXT_INDEX")
                || artifact.getArtifactType().equals("VECTOR_INDEX");
        return output.filter(value -> (generated ? value.hasQualifiedGeneratedValueOutput()
                && !value.hasQualifiedNativeIndexOutput()
                : index && value.hasQualifiedNativeIndexOutput() && !value.hasQualifiedGeneratedValueOutput())
                && value.getCatalog().equals(artifact.getStorageAuthority().getCatalog())).isPresent();
    }

    private static void requireOrdinaryReaders(TaskRequest request, boolean managedOss) {
        if ((!managedOss && request.getSplitsList().stream().anyMatch(ExactSourceReadContract::isManagedOssParquetRead))
                || NativeScalarReadTaskQualification.containsScalar(request)
                || NativeOfficialReadTaskQualification.containsOfficial(request)
                || NativeRealtimeHistoryReadTaskQualification.containsHistory(request)
                || org.pangrova.protocol.catalog.PaimonOssLogicalReadContract.containsCandidate(request)) {
            throw new IllegalArgumentException("Selected read requires its separately qualified original task owner");
        }
    }

    private static LinkedHashMap<CatalogExecutionBinding, Optional<WriteOutputBinding>> connectorBindings(
            TaskRequest request) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        var bindings = new LinkedHashMap<CatalogExecutionBinding, Optional<WriteOutputBinding>>();
        if (output.hasLance()) bindings.put(output.getLance().getCatalog(), Optional.of(output));
        if (output.hasPhysical()) bindings.put(output.getPhysical().getCatalog(), Optional.of(output));
        for (var split : request.getSplitsList()) {
            if (split.hasCatalog()) bindings.putIfAbsent(split.getCatalog(), Optional.empty());
        }
        return bindings;
    }

    private static void addArtifactBinding(ArtifactStorageAuthority authority, boolean qualification,
            LinkedHashMap<CatalogExecutionBinding, Optional<WriteOutputBinding>> bindings,
            LinkedHashMap<CatalogExecutionBinding, ArtifactStorageAuthority> localArtifacts) {
        validateArtifactAuthority(authority, qualification);
        bindings.putIfAbsent(authority.getCatalog(), Optional.empty());
        if (!authority.getRequireS3Version() && !ArtifactStorageAuthorityContract.isOssCandidate(authority)) {
            localArtifacts.putIfAbsent(authority.getCatalog(), authority);
        }
    }

    private static void validateArtifactAuthority(ArtifactStorageAuthority authority, boolean qualification) {
        if (qualification) ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(authority);
        else ArtifactStorageAuthorityContract.validate(authority);
    }

    private static LinkedHashMap<CatalogExecutionBinding, ArtifactStorageAuthority> qualifiedArtifactBindings(
            TaskRequest request, Optional<TrainingReadDetail> trainingRead, boolean qualification,
            Optional<org.pangrova.protocol.v2.ObjectStoreExecutionBinding> originalArtifactOutput) {
        var qualified = new LinkedHashMap<CatalogExecutionBinding, ArtifactStorageAuthority>();
        if (!qualification) return qualified;
        for (var operator : request.getOperatorBindingsList()) {
            var artifact = operator.getOutputArtifact();
            if (artifact.hasStorageAuthority() && !isIndependentArtifactOutput(artifact, originalArtifactOutput)
                    && ArtifactStorageAuthorityContract.isOssCandidate(artifact.getStorageAuthority())) {
                if (request.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_EXPORT
                        || !artifact.getArtifactType().equals("TABULAR_EXPORT")
                        || artifact.getTabularOutputCohort()
                                != TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1
                        || !artifact.hasTabularOutputSchema()) {
                    throw new IllegalArgumentException("Private qualified OSS output requires ordered Native export");
                }
                if (qualified.putIfAbsent(artifact.getStorageAuthority().getCatalog(),
                        artifact.getStorageAuthority()) != null) {
                    throw new IllegalArgumentException("Private OSS artifact requires one ordered output");
                }
            }
        }
        trainingRead.filter(read -> read.hasStorageAuthority()
                && ArtifactStorageAuthorityContract.isOssCandidate(read.getStorageAuthority())).ifPresent(read ->
                    qualified.put(read.getStorageAuthority().getCatalog(), read.getStorageAuthority()));
        if (!qualified.isEmpty() && (qualified.size() != 1
                || request.getExecutionOptions().hasWrite()
                || request.getSplitsList().stream().anyMatch(split -> qualified.containsKey(split.getCatalog())))) {
            // This lease authorizes only artifact I/O. An ordinary OSS source
            // or write requires its independent exact Native qualification.
            throw new IllegalArgumentException("Private OSS artifact lease must not bind ordinary source or write I/O");
        }
        return qualified;
    }

    private static void requireLocations(TaskRequest request, Optional<TrainingReadDetail> trainingRead,
            CatalogExecutionBinding catalog, CatalogControlLease lease, boolean qualification,
            PhysicalProjection projection) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        if (output.hasLance() && output.getLance().getCatalog().equals(catalog)) {
            lease.requireDatasetLocation(output.getLance().getDatasetUri());
            if (output.getLance().hasBaseSnapshot()) {
                WorkerStorageRevisionScope.requireSourceSnapshot(output.getLance().getBaseSnapshot(),
                        lease.storageBinding());
            }
            if (output.getLance().hasOriginalInputTask()) {
                var issued = org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.require(request);
                var authority = issued.getStorageAuthority();
                lease.requireDatasetLocation(authority.getRootUri());
                requireRevisionScope(authority, lease.storageBinding());
                issued.getObjectUrisList().forEach(uri -> {
                    lease.requireDatasetLocation(uri);
                    requireArtifactChild(authority, uri, false);
                });
            }
        }
        if (output.hasPhysical() && output.getPhysical().getCatalog().equals(catalog)) {
            lease.requireDatasetLocation(output.getPhysical().getAllocationPrefix());
            lease.requireDatasetLocation(output.getPhysical().getAttemptPrefix());
            output.getPhysical().getFilesList().forEach(file -> lease.requireDatasetLocation(file.getOpaqueLocation()));
        }
        for (var operator : request.getOperatorBindingsList()) {
            var artifact = operator.getOutputArtifact();
            if (artifact.hasStorageAuthority() && artifact.getStorageAuthority().getCatalog().equals(catalog)) {
                var authority = artifact.getStorageAuthority();
                lease.requireDatasetLocation(authority.getRootUri());
                requireArtifactRevisionScope(authority, lease.storageBinding(), qualification);
                lease.requireDatasetLocation(artifact.getStagingUri());
                requireArtifactChild(authority, artifact.getStagingUri(), true);
            }
        }
        trainingRead.filter(read -> read.hasStorageAuthority()
                && read.getStorageAuthority().getCatalog().equals(catalog)).ifPresent(read -> {
                    var authority = read.getStorageAuthority();
                    lease.requireDatasetLocation(authority.getRootUri());
                    requireArtifactRevisionScope(authority, lease.storageBinding(), qualification);
                    read.getObjectRangesList().forEach(range -> {
                        lease.requireDatasetLocation(range.getObject().getOpaqueUri());
                        requireArtifactChild(authority, range.getObject().getOpaqueUri(), false);
                    });
                });
        requireSplitLocations(request, catalog, lease, projection);
    }

    private static void requireSplitLocations(TaskRequest request, CatalogExecutionBinding catalog,
            CatalogControlLease lease, PhysicalProjection projection) {
        for (var split : request.getSplitsList()) {
            if (split.getCatalog().equals(catalog)) {
                if (split.getFileDetail().getIndexEvalHintsCount() != 0) {
                    WorkerStorageRevisionScope.requireScalarHints(request.getTaskKind(), split, lease.storageBinding());
                }
                if (PaimonAcceptedSnapshotReadContract.isCandidate(split)) {
                    requirePaimonMetadataLocation(request, split, lease);
                    continue;
                }
                lease.requireDatasetLocation(split.getOpaqueLocation());
                if (split.hasFileDetail() && split.getFileDetail().hasScanPartition()) {
                    var partition = split.getFileDetail().getScanPartition();
                    if (partition.hasExactReadReceipts()) {
                        requireSelectedLanceRead(request, split, partition, lease,
                                java.util.Objects.requireNonNull(projection));
                    } else if (partition.hasAcceptedSnapshot()) {
                        WorkerStorageRevisionScope.requireSourceSnapshot(
                                partition.getAcceptedSnapshot(), lease.storageBinding());
                    }
                }
                if (split.hasIcebergExactTableRoot() || split.hasPaimonExactTableRoot()) {
                    WorkerStorageRevisionScope.sourceFileLocation(split, lease.storageBinding());
                }
                requirePhysicalFiles(split, lease);
            }
        }
    }

    static void requirePaimonMetadataLocation(TaskRequest request, DataSplit split, CatalogControlLease lease) {
        var tenant = request.getSecurity().getTenantId();
        var storage = lease.storageBinding();
        if (request.getTaskKind() != TaskKind.TASK_KIND_READ || !storage.getCatalog().equals(split.getCatalog())
                || !storage.getTenantId().equals(tenant) || !storage.hasS3() || storage.hasOss()) {
            throw new SecurityException("Accepted Paimon metadata requires its registered S3 catalog read lease");
        }
        String root = PaimonAcceptedSnapshotReadContract.requireRoot(split, tenant);
        lease.requireDatasetLocation(root);
        if (split.getFileDetail().getSystemTable().getPaimonAcceptedSnapshot().hasManifestRevision()) {
            lease.requireDatasetLocation(split.getOpaqueLocation());
            WorkerStorageRevisionScope.requireAcceptedManifest(split, storage, root);
        }
    }

    static void requireSelectedLanceRead(TaskRequest request, DataSplit split,
            ScanPartitionDetail partition, CatalogControlLease lease) {
        requireSelectedLanceRead(request, split, partition, lease, selectedProjection(request));
    }

    private static void requireSelectedLanceRead(TaskRequest request, DataSplit split,
            ScanPartitionDetail partition, CatalogControlLease lease, PhysicalProjection projection) {
        var selected = NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition);
        if (!projection.requireSplit(split).equals(partition.getExactReadReceipts().getPhysicalProjectionList())) {
            throw new IllegalArgumentException("Selected Lance receipt differs from its bound physical projection");
        }
        var source = partition.getAcceptedSnapshot();
        boolean readTask = request.getTaskKind() == TaskKind.TASK_KIND_READ;
        boolean retainedExport = request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                || request.getTaskKind() == TaskKind.TASK_KIND_SHUFFLE_WRITE;
        if ((!readTask && !retainedExport)
                || !ConnectorFormat.LANCE.connectorId().equals(split.getConnectorId())
                || split.getFileDetail().getFileFormat() != FileFormat.FILE_FORMAT_LANCE
                || !source.getTenantId().equals(request.getSecurity().getTenantId())
                || !source.getDatasetUri().equals(split.getOpaqueLocation())
                || !Long.toString(source.getVersion()).equals(split.getSourceSnapshot())
                || !split.getDataObjectId().equals(source.getTableId() + ":"
                        + source.getVersion() + ":" + partition.getPartitionId())
                || split.getStartOffset() != 0 || split.getLength() != 0) {
            throw new SecurityException("Exact Lance read receipts differ from their original task");
        }
        WorkerStorageRevisionScope.requireSourceSnapshot(source, lease.storageBinding());
        lease.requireDatasetLocation(selected.manifest().uri());
        selected.objects().forEach(object -> lease.requireDatasetLocation(object.uri()));
    }

    private static PhysicalProjection selectedProjection(TaskRequest request) {
        if (request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT
                || request.getTaskKind() == TaskKind.TASK_KIND_SHUFFLE_WRITE) {
            var projection = NativeDatasetReadPlanCodec.retainedExportProjection(request);
            NativeDatasetReadPlanCodec.requireRetainedReadBudget(request, projection);
            return projection;
        }
        if (request.getOperatorBindingsCount() != 0 || request.getSubstraitPlan().isEmpty()) {
            throw new IllegalArgumentException("Selected Lance read requires its bound ordinary physical plan");
        }
        try {
            return NativeDatasetReadPlanCodec.physicalProjection(
                    org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(request.getSubstraitPlan()));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Selected Lance read plan is malformed", malformed);
        }
    }

    /** Compare the frozen non-secret route with the actual admitted Worker-local deployment. */
    static void requireRevisionScope(ArtifactStorageAuthority authority, ObjectStoreExecutionBinding storage) {
        ArtifactStorageAuthorityContract.validate(authority);
        if (!authority.getCatalog().equals(storage.getCatalog())) {
            throw new SecurityException("Artifact revision scope differs from its local deployment");
        }
        WorkerStorageRevisionScope.require(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                authority.getRootUri(), authority.getExactRevisionScopeSha256(), storage);
    }

    private static void requireArtifactRevisionScope(ArtifactStorageAuthority authority,
            ObjectStoreExecutionBinding storage, boolean qualification) {
        if (qualification && ArtifactStorageAuthorityContract.isOssCandidate(authority)) {
            WorkerStorageRevisionScope.requireQualifiedTrainingArtifact(authority, storage);
        } else {
            requireRevisionScope(authority, storage);
        }
    }

    private static Optional<TrainingReadDetail> directTrainingRead(TaskRequest request, boolean qualification) {
        // The internal range carrier is a complete direct result task only.
        // Do not parse ordinary scans or write tasks a second time.
        if (request.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ
                || !request.getExecutionOptions().getDirectResultOutput()
                || request.getSplitsCount() != 0 || request.getOperatorBindingsCount() != 0
                || request.getExchangeInputsCount() != 0 || request.getSubstraitPlan().isEmpty()) {
            return Optional.empty();
        }
        try {
            var plan = io.substrait.proto.Plan.parseFrom(request.getSubstraitPlan());
            if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()
                    || !plan.getRelations(0).getRoot().getInput().hasExtensionLeaf()) {
                return Optional.empty();
            }
            var detail = plan.getRelations(0).getRoot().getInput().getExtensionLeaf().getDetail();
            if (!detail.is(RelationDetailEnvelope.class)) return Optional.empty();
            var envelope = detail.unpack(RelationDetailEnvelope.class);
            if (envelope.hasRetainedBlobRead()) {
                throw new IllegalArgumentException("Retained Blob result requires its independently enrolled owner");
            }
            if (!envelope.hasTrainingRead()) return Optional.empty();
            var read = envelope.getTrainingRead();
            if (qualification) {
                org.pangrova.protocol.substrait.TrainingReadContract.validateQualifiedCandidate(read);
            } else {
                org.pangrova.protocol.substrait.TrainingReadContract.validate(read);
            }
            return Optional.of(read);
        } catch (com.google.protobuf.InvalidProtocolBufferException error) {
            throw new IllegalArgumentException("Malformed Native result relation", error);
        }
    }

    private static void requireArtifactChild(ArtifactStorageAuthority authority, String uri, boolean equal) {
        if (!ArtifactStorageAuthorityContract.contains(authority, uri, equal)) {
            throw new IllegalArgumentException("Artifact location escapes its admitted generation root");
        }
    }

    static void requirePhysicalFiles(org.pangrova.protocol.v2.DataSplit split, CatalogControlLease lease) {
        if (!split.hasFileDetail()) return;
        var detail = DataSplitProtoCodec.fileDetail(split);
        if (detail.getPhysicalFileScan().hasDeletionVector()) {
            lease.requireDatasetLocation(detail.getPhysicalFileScan().getDeletionVector().getOpaqueLocation());
        }
        for (var delete : detail.getIceberg().getDeleteFilesList()) {
            lease.requireDatasetLocation(delete.getOpaqueLocation());
            if (!delete.getDeletionVectorLocation().isEmpty()) {
                lease.requireDatasetLocation(delete.getDeletionVectorLocation());
            }
        }
        for (var level : detail.getPaimon().getLsmLevelsList()) {
            for (var file : level.getFilesList()) {
                lease.requireDatasetLocation(file.getOpaqueLocation());
                if (file.getScan().hasDeletionVector()) {
                    lease.requireDatasetLocation(file.getScan().getDeletionVector().getOpaqueLocation());
                }
            }
        }
    }
}
