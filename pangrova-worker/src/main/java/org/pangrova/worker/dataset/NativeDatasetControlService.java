package org.pangrova.worker.dataset;

import org.pangrova.worker.catalog.WorkerStorageRevisionScope;

import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.worker.exception.ControlDeadlineExceededException;

import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;

import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeRealtimeGenesisCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeDatasetMutationCodec;
import org.pangrova.protocol.catalog.NativeLanceBlobCodec;
import org.pangrova.protocol.catalog.LanceExternalManifestCodec;
import org.pangrova.protocol.v2.LanceExternalManifestObservationRequest;
import org.pangrova.protocol.v2.LanceExternalManifestObservationResult;
import org.pangrova.protocol.catalog.LanceBlobStageControlCodec;
import org.pangrova.protocol.catalog.LanceBlobStageMemberCodec;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;
import org.pangrova.protocol.v2.LanceBlobStageMemberRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.catalog.NativeRetainedManifestScan;
import org.pangrova.protocol.v2.LanceBlobExtentProofRequest;
import org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment;
import org.pangrova.protocol.v2.LanceBlobExtentProofResult;
import org.pangrova.protocol.v2.LanceBlobPlanRequest;
import org.pangrova.protocol.v2.LanceBlobPlanResult;
import org.pangrova.protocol.v2.LanceBlobReadRequest;
import org.pangrova.protocol.v2.LanceBlobReadResult;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.catalog.NativeSchemaMutationObservationCodec;
import org.pangrova.protocol.catalog.NativeRowDeletionObservationCodec;
import org.pangrova.protocol.v2.ObserveSchemaMutationRequest;
import org.pangrova.protocol.v2.ObserveRowDeletionRequest;
import org.pangrova.protocol.v2.ObserveRowDeletionResult;
import org.pangrova.protocol.v2.ObserveSchemaMutationResult;
import org.pangrova.protocol.source.SourceCleanupCodec;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadResult;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.memory.AllocationListener;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.task.TaskManager;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/** Authenticated Worker metadata control; never opens a page source or sink. */
@ThreadSafe
public final class NativeDatasetControlService implements AutoCloseable {
    public static final int MAX_REQUEST_BYTES = 16 * 1024 * 1024;
    private static final int MAX_OBJECT_PAGES = 4096;
    private static final int MAX_FRAGMENTS = 4096;
    private static final int MAX_MANAGED_BLOB_COLUMN_LENGTH = 1024;
    private static final int MAX_SCHEMA_NAMES = 4096;
    private final TaskManager tasks;
    private final WorkerCatalogRuntime catalogs;
    private final AllocationListener nativeAllocationListener;
    private final AtomicBoolean nativeDrainUnconfirmed = new AtomicBoolean();
    private final NativeDatasetControlAdmission admission = new NativeDatasetControlAdmission();
    private final NativeLanceStageControl blobStages;
    private final OrdinaryPublicationControl ordinaryPublication;
    private final NativeScalarIndexControl scalarIndex;
    private final NativeOfficialIndexControl officialIndex;
    private final NativeOfficialIndexReadControl officialRead;
    private final NativeOssBlobReadControl ossBlobRead;
    private final NativeLanceOssSelectedPlanningControl ossSelectedPlanning;
    private final NativeScalarIndexReadControl scalarRead;
    private final NativeRealtimeEventControl realtimeEvents;
    private final NativeRealtimeHistoryControl realtimeHistory;
    private volatile java.util.function.Function<org.pangrova.protocol.v2.DatasetScanPartitionsRequest,java.util.Map<String,Integer>> protectedManifestVerifier;
    /** This is an original mTLS Meta verifier installed at Worker startup. It grants no catalog storage binding. */
    public synchronized void installProtectedManifestVerifier(java.util.function.Function<org.pangrova.protocol.v2.DatasetScanPartitionsRequest,java.util.Map<String,Integer>> verifier) {
        if(protectedManifestVerifier!=null)throw new IllegalStateException("Protected manifest verifier already installed");
        protectedManifestVerifier=Objects.requireNonNull(verifier);
    }
    private volatile java.util.function.Function<org.pangrova.protocol.v2.DatasetScanPartitionsRequest,com.google.protobuf.ByteString> scalarVerifier;
    public synchronized void installOrdinaryScalarManifestVerifier(java.util.function.Function<org.pangrova.protocol.v2.DatasetScanPartitionsRequest,com.google.protobuf.ByteString> value){
        if(scalarVerifier!=null)throw new IllegalStateException("Ordinary scalar manifest verifier already installed");scalarVerifier=Objects.requireNonNull(value);
    }
    private volatile java.util.function.Function<org.pangrova.protocol.v2.DatasetScanPartitionsRequest,com.google.protobuf.ByteString> qualityVerifier;
    public synchronized void installQualityManifestVerifier(java.util.function.Function<org.pangrova.protocol.v2.DatasetScanPartitionsRequest,com.google.protobuf.ByteString> value){
        if(qualityVerifier!=null)throw new IllegalStateException("Quality manifest verifier already installed");
        qualityVerifier=Objects.requireNonNull(value);
    }
    @FunctionalInterface public interface BlobReadWitness{
        void advance(org.pangrova.protocol.catalog.OriginalBlobReadControlCommand actual,com.google.protobuf.ByteString ticket,com.google.protobuf.ByteString joined);
    }
    private volatile BlobReadWitness originalBlobReadWitness;
    public synchronized void installBlobReadWitness(BlobReadWitness value){
        if(originalBlobReadWitness!=null)throw new IllegalStateException("Original read enrollment cannot be replaced");originalBlobReadWitness=Objects.requireNonNull(value);
    }
    private volatile Optional<ExtentEnrollment> localExtentRole = Optional.empty();

    /** Creates the synchronous control service with the production catalog authority. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs) {
        this(tasks, catalogs, null);
    }

    /** The existing runtime allocation owner funds private metadata planning. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener) {
        this(tasks, catalogs, nativeAllocationListener, null);
    }

    /** Includes the private original-publication service only when explicitly assembled on this Worker. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener, OrdinaryPublicationControl ordinaryPublication) {
        this(tasks, catalogs, nativeAllocationListener, ordinaryPublication, null);
    }

    /** Installs only the independently qualified private scalar stage owner; normal discovery remains absent. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener, OrdinaryPublicationControl ordinaryPublication,
            NativeScalarIndexControl scalarIndex) {
        this(tasks, catalogs, nativeAllocationListener, ordinaryPublication, scalarIndex, null);
    }

    /** Installs only the separately qualified original scalar read planner, never by default. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener, OrdinaryPublicationControl ordinaryPublication,
            NativeScalarIndexControl scalarIndex, NativeScalarIndexReadControl scalarRead) {
        this(tasks, catalogs, nativeAllocationListener, ordinaryPublication, scalarIndex, scalarRead, null);
    }

    /** Installs the original event owner only with its independently qualified private proof port. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener, OrdinaryPublicationControl ordinaryPublication,
            NativeScalarIndexControl scalarIndex, NativeScalarIndexReadControl scalarRead,
            NativeRealtimeEventControl realtimeEvents) {
        this(tasks, catalogs, nativeAllocationListener, ordinaryPublication, scalarIndex, scalarRead,
                realtimeEvents, null);
    }

    /** Installs the separately enrolled original official index owner; never the default. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener, OrdinaryPublicationControl ordinaryPublication,
            NativeScalarIndexControl scalarIndex, NativeScalarIndexReadControl scalarRead,
            NativeRealtimeEventControl realtimeEvents, NativeOfficialIndexControl officialIndex) {
        this(tasks, catalogs, nativeAllocationListener, ordinaryPublication, scalarIndex, scalarRead,
                realtimeEvents, officialIndex, null);
    }

    /** Actual original independent ranked-read role; no default installation. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener, OrdinaryPublicationControl ordinaryPublication,
            NativeScalarIndexControl scalarIndex, NativeScalarIndexReadControl scalarRead,
            NativeRealtimeEventControl realtimeEvents, NativeOfficialIndexControl officialIndex,
            NativeOfficialIndexReadControl officialRead) {
        this(tasks, catalogs, nativeAllocationListener, ordinaryPublication, scalarIndex, scalarRead,
                realtimeEvents, officialIndex, officialRead, null);
    }

    /** Explicit independently enrolled original OSS Blob read; ordinary bootstrap stays disabled. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener, OrdinaryPublicationControl ordinaryPublication,
            NativeScalarIndexControl scalarIndex, NativeScalarIndexReadControl scalarRead,
            NativeRealtimeEventControl realtimeEvents, NativeOfficialIndexControl officialIndex,
            NativeOfficialIndexReadControl officialRead,
            NativeOssBlobReadControl ossBlobRead) {
        this(tasks, catalogs, nativeAllocationListener, ordinaryPublication, scalarIndex, scalarRead,
                realtimeEvents, officialIndex, officialRead, ossBlobRead, null);
    }

    /** Explicit independent original retained-event read owner; ordinary bootstrap stays closed. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener, OrdinaryPublicationControl ordinaryPublication,
            NativeScalarIndexControl scalarIndex, NativeScalarIndexReadControl scalarRead,
            NativeRealtimeEventControl realtimeEvents, NativeOfficialIndexControl officialIndex,
            NativeOfficialIndexReadControl officialRead, NativeOssBlobReadControl ossBlobRead,
            NativeRealtimeHistoryControl realtimeHistory) {
        this(tasks, catalogs, nativeAllocationListener, ordinaryPublication, scalarIndex, scalarRead,
                realtimeEvents, officialIndex, officialRead, ossBlobRead, realtimeHistory, null);
    }

    /** Optional same-release OSS Dataset metadata, independent of the held Blob role. */
    public NativeDatasetControlService(TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener nativeAllocationListener, OrdinaryPublicationControl ordinaryPublication,
            NativeScalarIndexControl scalarIndex, NativeScalarIndexReadControl scalarRead,
            NativeRealtimeEventControl realtimeEvents, NativeOfficialIndexControl officialIndex,
            NativeOfficialIndexReadControl officialRead, NativeOssBlobReadControl ossBlobRead,
            NativeRealtimeHistoryControl realtimeHistory, NativeLanceOssSelectedPlanningControl ossSelectedPlanning) {
        this.ossSelectedPlanning = ossSelectedPlanning;
        this.realtimeHistory = realtimeHistory;
        this.ossBlobRead = ossBlobRead;
        this.officialRead = officialRead;
        this.officialIndex = officialIndex;
        this.realtimeEvents = realtimeEvents;
        this.scalarRead = scalarRead;
        this.scalarIndex = scalarIndex;
        this.ordinaryPublication = ordinaryPublication;
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.nativeAllocationListener = nativeAllocationListener;
        this.blobStages = new NativeLanceStageControl(tasks, catalogs, nativeAllocationListener);
    }

    /** Trusted startup owner only; no request can install or replace the signed local role. */
    @org.pangrova.common.api.annotation.Internal
    public synchronized void installQualifiedExtentRead(ExtentEnrollment role) {
        if (localExtentRole.isPresent()) throw new IllegalStateException("Original extent control already enrolled");
        localExtentRole = Optional.of(Objects.requireNonNull(role));
    }

    static void requireLocalExtentRole(RuntimeCommand command, Optional<ExtentEnrollment> admitted)
            throws InvalidProtocolBufferException {
        if (requireLocalExtentStageRole(command, admitted)) return;
        if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ) {
            var partition = command.getPayload().unpack(DatasetPlanPartitionReadRequest.class).getManifestPartition();
            if (partition.getAcceptedSnapshot().getClosureProfileValue() == 2) {
                admitted.orElseThrow(() -> new IllegalStateException(
                        "Original typed extent planning requires an independently signed ABI49 Worker"))
                        .requireSource(partition.getAcceptedSnapshot(),
                                partition.getExactReadReceipts().getExtentRoleSha256());
            }
            return;
        }
        if (!isTypedBlobRead(command)) return;
        var role = admitted.orElseThrow(() -> new IllegalStateException(
                "Original typed extent control requires an independently signed ABI49 Worker"));
        if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF) {
            var request = command.getPayload().unpack(LanceBlobExtentProofRequest.class);
            role.requireSource(request.getCurrent().getSnapshot(), request.getExtentRoleSha256());
        } else {
            var selection = command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN
                    ? command.getPayload().unpack(LanceBlobPlanRequest.class).getSelection()
                    : command.getPayload().unpack(LanceBlobReadRequest.class).getSelection();
            role.requireSource(selection.getAcceptedSnapshot(), selection.getExtentRoleSha256());
        }
    }

    private static boolean requireLocalExtentStageRole(RuntimeCommand command, Optional<ExtentEnrollment> admitted)
            throws InvalidProtocolBufferException {
        var origin = extentStageOrigin(command);
        if (origin == null) return false;
        var stage = origin.stage();
        if (stage.getClosureProfileValue() != 2) {
            if (origin.creation() != null) {
                throw new IllegalArgumentException("Original Blob CREATE extent cannot downgrade to legacy");
            }
            return false;
        }
        var role = admitted.orElseThrow(() -> new IllegalStateException(
                "Original typed extent stage requires an independently signed ABI49 Worker"));
        boolean requiresOrigin =
                command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE
                || command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE;
        if (requiresOrigin ? (origin.parent() == null) == (origin.creation() == null)
                : origin.parent() != null || origin.creation() != null) {
            throw new IllegalArgumentException("Original extent stage requires exactly its CREATE or APPEND origin");
        }
        if (origin.creation() != null) {
            var creation = stage.hasInput()
                    ? org.pangrova.protocol.catalog.LanceBlobExtentProfile.genesis(stage)
                    : org.pangrova.protocol.catalog.LanceBlobExtentProfile.genesis(
                            stage, origin.creation(), origin.physicalSchema());
            role.requireStageGenesis(creation);
        } else if (origin.parent() != null) {
            role.requireStageSource(origin.parent().getSnapshot(), origin.parent().getClosureProfileValue() == 2);
        } else {
            String expectedProvider = stage.getDatasetUri().startsWith("oss://") ? "LANCE:OSS:"
                    : stage.getDatasetUri().startsWith("s3://") ? "LANCE:S3:" : "";
            if (expectedProvider.isEmpty() || !role.cohort().startsWith(expectedProvider)) {
                throw new IllegalStateException("Original extent stage differs from its signed provider");
            }
        }
        return true;
    }

    private record ExtentStageOrigin(LanceBlobStageControlRequest stage,
            org.pangrova.protocol.v2.LanceBlobAppendBase parent,
            org.pangrova.protocol.v2.SourcePublicationReservation creation, ByteString physicalSchema) {}

    private static ExtentStageOrigin extentStageOrigin(RuntimeCommand command)
            throws InvalidProtocolBufferException {
        LanceBlobStageControlRequest stage;
        org.pangrova.protocol.v2.LanceBlobAppendBase parent = null;
        org.pangrova.protocol.v2.SourcePublicationReservation creation = null;
        ByteString physicalSchema = ByteString.EMPTY;
        switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE, RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE, RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT -> {
                stage = command.getPayload().unpack(LanceBlobStageControlRequest.class);
                if (stage.hasInput()) {
                    var input = stage.getInput();
                    if (input.hasAppendBase()) parent = input.getAppendBase();
                    if (input.hasCreateReservation()) {
                        creation = input.getCreateReservation();
                        physicalSchema = input.getAllocation().getDatasetSchemaFenceSha256().getDigest();
                    }
                }
            }
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY ->
                stage = command.getPayload().unpack(LanceBlobStageMemberRequest.class).getStage();
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE -> {
                var request = command.getPayload().unpack(LanceBlobCandidateObserveRequest.class);
                stage = request.getStage();
                var selection = request.getSelection();
                if (selection.hasAppendBase()) parent = selection.getAppendBase();
                if (selection.hasCreateReservation()) {
                    creation = selection.getCreateReservation();
                    physicalSchema = selection.getInventory().getPhysicalSchemaSha256();
                }
            }
            default -> {
                return null;
            }
        }
        return new ExtentStageOrigin(stage, parent, creation, physicalSchema);
    }

    /** Acquires admission before buffering a bounded binary request body. */
    public byte[] execute(InputStream body) throws IOException {
        Objects.requireNonNull(body, "body");
        try (var slot = admission.acquire()) {
            byte[] bytes = body.readNBytes(MAX_REQUEST_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_REQUEST_BYTES) {
                throw new IllegalArgumentException(
                        "Native dataset control body exceeds metadata limits");
            }
            RuntimeCommand command = parse(bytes);
            if(command.hasOriginalBlobReadControlSha256()){
                requireMetadataEnvelope(command);
                if(originalBlobReadWitness==null || command.getOriginalBlobReadControlSha256().size()!=32 || !isTypedBlobRead(command))throw new SecurityException("Not original typed Blob read");
                org.pangrova.protocol.catalog.OriginalBlobReadControlCommand.from(command);
            }
            if (command.getCommandType()==RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS) {
                var scan=command.getPayload().unpack(org.pangrova.protocol.v2.DatasetScanPartitionsRequest.class);
                if(scan.hasProtectedManifestInput() || scan.hasOrdinaryScalarManifest() || scan.hasQualityManifest()){
                    requireMetadataEnvelope(command);
                    return protectedManifest(command,scan);
                }
            }
            // Both ordinary and dedicated OSS paths must prove the local signed exact source before provider access.
            requireLocalExtentRole(command, localExtentRole);
            if (NativeLanceOssSelectedPlanningControl.isOriginal(command)) {
                requireMetadataEnvelope(command);
                if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE
                        || command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION) {
                    validate(command);
                }
                if (ossSelectedPlanning == null) {
                    throw new IllegalStateException("No qualified original OSS Dataset metadata owner");
                }
                return ossSelectedPlanning.execute(command, catalogs, (lease, memory, deadline) ->
                        executeJoined(command, lease, memory, deadline));
            }
            if (NativeOssBlobReadControl.isOriginal(command)) {
                if (isTypedBlobRead(command)) requireMetadataEnvelope(command);
                if (ossBlobRead == null) throw new IllegalStateException("No qualified original OSS Blob read");
                return ossBlobRead.execute(command, catalogs, (lease, memory, deadline) ->
                        executeJoined(command, lease, memory, deadline));
            }
            if (command.getCommandType() == RuntimeCommandType
                    .RUNTIME_COMMAND_TYPE_PREPARE_REALTIME_EVENT_INITIALIZATION
                    || command.getCommandType() == RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_OBSERVE_REALTIME_EVENT_INITIALIZATION) {
                if (realtimeEvents == null) throw new IllegalStateException("No qualified original event control");
                return realtimeEvents.executeInitialization(command,
                        command.getCommandType() == RuntimeCommandType
                            .RUNTIME_COMMAND_TYPE_PREPARE_REALTIME_EVENT_INITIALIZATION);
            }
            if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_MERGE) {
                if (realtimeEvents == null) throw new IllegalStateException("No qualified original event control");
                return realtimeEvents.executeMerge(command);
            }
            if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_HISTORY_OBSERVE) {
                if (realtimeHistory == null) {
                    throw new IllegalStateException("No qualified original retained event read owner");
                }
                return realtimeHistory.observe(command);
            }
            if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_REALTIME_EVENT_STORE_OBSERVE
                    || command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_REALTIME_EVENT_PUBLISH) {
                if (realtimeEvents == null) throw new IllegalStateException("No qualified original event control");
                return realtimeEvents.execute(command,
                        command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_REALTIME_EVENT_PUBLISH);
            }
            if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_SCALAR_INDEX_READ_PLAN) {
                if (scalarRead == null) throw new IllegalStateException("No qualified scalar retained read planner");
                return scalarRead.plan(command);
            }
            if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_OFFICIAL_INDEX_READ_PLAN) {
                if (officialRead == null) {
                    throw new IllegalStateException("No qualified original official read planner");
                }
                return officialRead.plan(command);
            }
            if (NativeOfficialIndexControl.isCommand(command.getCommandType())) {
                if (officialIndex == null) {
                    throw new IllegalStateException("No qualified original official index owner");
                }
                return officialIndex.execute(command);
            }
            if (NativeScalarIndexControl.isCommand(command.getCommandType())) {
                if (scalarIndex == null) throw new IllegalStateException("No qualified original scalar stage owner");
                return scalarIndex.execute(command);
            }
            Intent intent = validate(command);
            if (LanceBlobStageControlCodec.isStageCommand(command.getCommandType())) {
                return blobStages.execute(command);
            }
            if (LanceBlobStageMemberCodec.isMemberCommand(command.getCommandType())) {
                return blobStages.executeMember(command);
            }
            if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE) {
                return blobStages.observeCandidate(command);
            }
            if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE
                    && intent.output().orElseThrow().getLance().hasOrdinaryFile()) {
                if (ordinaryPublication == null) {
                    throw new IllegalStateException("No confirmed ordinary publication service");
                }
                var request = command.getPayload().unpack(PrepareDistributedWriteRequest.class);
                var settled = ordinaryPublication.prepare(catalogs, request, () -> {
                    requireDeadline(intent.deadline());
                    tasks.verifyControlEpochForAdmission(request.getControlEpoch());
                    tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
                });
                return RuntimeCommandResponse.newBuilder().setSuccess(true)
                        .setPayload(com.google.protobuf.Any.pack(settled)).build().toByteArray();
            }
            boolean schemaOnly = command.getCommandType()
                    == RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT;
            try (var catalog = schemaOnly
                    ? catalogs.leaseSchema(intent.catalog(), intent.security())
                    : catalogs.leaseControl(intent.catalog(), intent.security(), intent.output())) {
                return executeCatalog(command, intent, catalog);
            }
        }
    }

    private byte[] executeCatalog(RuntimeCommand command, Intent intent, CatalogControlLease catalog)
            throws IOException {
        requireDeadline(intent.deadline());
        if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_EXTERNAL_MANIFEST_OBSERVE) {
            return executeExternalObservation(command, intent.deadline());
        }
        if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT) {
            var schema = command.getPayload().unpack(DatasetSchemaFingerprintRequest.class);
            if (schema.hasEventGenesis()) {
                if (realtimeEvents == null) throw new IllegalStateException("No qualified original event control");
                realtimeEvents.confirmGenesis(command, schema);
                var response = executeJoined(command, catalog, schema.getEventGenesis().getMetadataBudgetBytes(),
                        intent.deadline());
                realtimeEvents.requireGenesis(command, schema);
                return response;
            }
        }
        if (intent.output().isPresent()) {
            catalog.requireDatasetLocation(
                    intent.output().get().getLance().getDatasetUri());
        }
        if (command.getCommandType()
                == org.pangrova.protocol.v2.RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS) {
            var request = command.getPayload().unpack(
                    org.pangrova.protocol.v2.DatasetScanPartitionsRequest.class);
            catalog.requireDatasetLocation(request.getDatasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(request.getAcceptedSnapshot(),
                    catalog.storageBinding());
            if (request.hasRetainedManifest()) {
                return executeJoined(command, catalog, request.getMetadataBudgetBytes(), intent.deadline());
            }
        }
        if (command.getCommandType()
                == org.pangrova.protocol.v2.RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ) {
            return executePlan(command, catalog);
        }
        if (command.getCommandType()
                == org.pangrova.protocol.v2.RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE) {
            var request = command.getPayload().unpack(
                    org.pangrova.protocol.v2.PrepareDistributedWriteRequest.class);
            var dataset = request.getOutputBinding().getLance().getDatasetUri();
            WorkerStorageRevisionScope.requireSource(dataset,
                    request.getReservation().getExactRevisionScopeSha256(), catalog.storageBinding());
            if (request.getReservation().hasBaseSnapshot()) {
                WorkerStorageRevisionScope.requireSourceSnapshot(
                        request.getReservation().getBaseSnapshot(), catalog.storageBinding());
            }
        }
        if (command.getCommandType()
                == org.pangrova.protocol.v2.RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE) {
            var request = command.getPayload().unpack(
                    org.pangrova.protocol.v2.PrepareRowDeleteRequest.class);
            catalog.requireDatasetLocation(request.getDatasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(
                    request.getSource().getAcceptedSnapshot(), catalog.storageBinding());
            return executeMutation(command, catalog, request.getSource(), intent.deadline());
        }
        if (command.getCommandType()
                == org.pangrova.protocol.v2.RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_PREPARE_SCHEMA_EVOLUTION) {
            var request = command.getPayload().unpack(
                    org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest.class);
            catalog.requireDatasetLocation(request.getDatasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(
                    request.getSource().getAcceptedSnapshot(), catalog.storageBinding());
            return executeMutation(command, catalog, request.getSource(), intent.deadline());
        }
        if (command.getCommandType()
                == org.pangrova.protocol.v2.RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_OBSERVE_SCHEMA_MUTATION) {
            var request = command.getPayload().unpack(ObserveSchemaMutationRequest.class);
            var source = request.getPreparation().getSource();
            catalog.requireDatasetLocation(request.getPreparation().getDatasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(source.getAcceptedSnapshot(),
                    catalog.storageBinding());
            return executeMutation(command, catalog, source, intent.deadline());
        }
        if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF) {
            var request = command.getPayload().unpack(LanceBlobExtentProofRequest.class);
            var current = request.getCurrent().getSnapshot();
            catalog.requireDatasetLocation(current.getDatasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(current, catalog.storageBinding());
            for (var ancestor : request.getAncestorsList()) {
                var source = ancestor.getSnapshot();
                catalog.requireDatasetLocation(source.getDatasetUri());
                WorkerStorageRevisionScope.requireSourceSnapshot(source, catalog.storageBinding());
            }
            return executeJoined(command, catalog, NativeLanceBlobCodec.MAX_METADATA_BYTES, intent.deadline());
        }
        if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN) {
            var request = command.getPayload().unpack(LanceBlobPlanRequest.class);
            return executeBlob(command, catalog, request.getSelection(), intent.deadline());
        }
        if (command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ) {
            var request = command.getPayload().unpack(LanceBlobReadRequest.class);
            return executeBlob(command, catalog, request.getSelection(), intent.deadline());
        }
        if (command.getCommandType()
                == org.pangrova.protocol.v2.RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_CLEANUP_SOURCE_OBJECTS) {
            var request = command.getPayload().unpack(
                    org.pangrova.protocol.v2.CleanupSourceObjectsRequest.class);
            catalog.requireDatasetLocation(request.getDatasetUri());
            byte[] response = SourceExactCleanup.execute(request, catalog.storageBinding(), () -> {
                requireDeadline(intent.deadline());
                tasks.verifyControlEpochForAdmission(request.getControlEpoch());
                tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
            });
            requireNativeResponse(response, command);
            return response;
        }
        byte[] result =
                NativeRuntime.nativeCommand(
                        0,
                        command.toBuilder()
                                .addWorkerLocalStorageBindings(catalog.storageBinding())
                                .build()
                                .toByteArray());
        requireNativeResponse(result, command);
        return result;
    }

    /**
     * Keep the original catalog lease and the same node/global Native allocation owner
     * until the synchronous metadata call returns. This is a reservation, not a measured heap claim.
     */
    private byte[] executePlan(RuntimeCommand command, CatalogControlLease catalog)
            throws InvalidProtocolBufferException {
        var request = command.getPayload().unpack(DatasetPlanPartitionReadRequest.class);
        var source = NativeDatasetReadPlanCodec.requireRequest(request);
        var partition = request.getManifestPartition();
        var manifest = partition.getAcceptedSnapshot().getClosureProfileValue() == 2
                ? source.datasetUri() + "/" + source.manifestRelativePath()
                : NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition).manifest().uri();
        catalog.requireDatasetLocation(source.datasetUri());
        catalog.requireDatasetLocation(manifest);
        WorkerStorageRevisionScope.requireSourceSnapshot(partition.getAcceptedSnapshot(), catalog.storageBinding());
        if (nativeAllocationListener == null || nativeDrainUnconfirmed.get()) {
            throw new IllegalStateException("Retained read planning requires a confirmed original Native memory owner");
        }
        long granted = nativeAllocationListener.reserve(request.getMetadataBudgetBytes());
        boolean release = true;
        try {
            if (granted != request.getMetadataBudgetBytes()) {
                throw new org.pangrova.worker.exception.ControlAdmissionRejectedException();
            }
            requireDeadline(request.getDeadlineEpochMs());
            // Once entered, absence of a joined outcome is not release evidence.
            release = false;
            byte[] result = NativeRuntime.nativeCommand(0, command.toBuilder()
                    .addWorkerLocalStorageBindings(catalog.storageBinding()).build().toByteArray());
            requireNativeResponse(result, command);
            release = planMemoryReleased(result);
            return result;
        } finally {
            if (granted > 0 && release) nativeAllocationListener.unreserve(granted);
            if (!release) nativeDrainUnconfirmed.set(true);
        }
    }

    /** Use the same Native memory owner as private retained planning until the actual SDK joins. */
    private byte[] executeMutation(RuntimeCommand command, CatalogControlLease catalog,
            org.pangrova.protocol.v2.LanceMutationSource source, long deadline)
            throws InvalidProtocolBufferException {
        return executeJoined(command, catalog,
                Math.addExact(source.getMetadataBudgetBytes(), source.getDecodedByteBudget()), deadline);
    }

    /** Retained media reads reserve the shared memory owner through the joined SDK outcome. */
    private byte[] executeBlob(RuntimeCommand command, CatalogControlLease catalog, LanceBlobSelection selection,
            long deadline) throws InvalidProtocolBufferException {
        var accepted = selection.getAcceptedSnapshot();
        catalog.requireDatasetLocation(accepted.getDatasetUri());
        WorkerStorageRevisionScope.requireSourceSnapshot(accepted, catalog.storageBinding());
        return executeJoined(command, catalog,
                Math.addExact(selection.getMetadataBudgetBytes(), selection.getDecodedByteBudget()), deadline);
    }

    private byte[] executeJoined(RuntimeCommand command, CatalogControlLease catalog, long requested, long deadline)
            throws InvalidProtocolBufferException {
        if (nativeAllocationListener == null || nativeDrainUnconfirmed.get()) {
            throw new IllegalStateException("Native command requires a confirmed original memory owner");
        }
        long granted = nativeAllocationListener.reserve(requested);
        boolean release = true;
        try {
            if (granted != requested) throw new org.pangrova.worker.exception.ControlAdmissionRejectedException();
            requireDeadline(deadline);
            var actual=command.hasOriginalBlobReadControlSha256()?org.pangrova.protocol.catalog.OriginalBlobReadControlCommand.from(command):null;
            if(actual!=null)originalBlobReadWitness.advance(actual,command.getOriginalBlobReadControlSha256(),com.google.protobuf.ByteString.EMPTY);
            release=false;
            byte[] result = NativeRuntime.nativeCommand(0, command.toBuilder().clearOriginalBlobReadControlSha256()
                    .addWorkerLocalStorageBindings(catalog.storageBinding()).build().toByteArray());
            requireNativeResponse(result, command);
            // Success and the documented pre-open rejection outcomes joined their owners.
            // Any other failure keeps the reservation because drain is unproved.
            var response = RuntimeCommandResponse.parseFrom(result);
            release = response.getSuccess() || rejectedBeforeEntry(response);
            if(actual!=null){
                var joined=actual.joined(command,result);
                originalBlobReadWitness.advance(actual,command.getOriginalBlobReadControlSha256(),joined);
            }
            return result;
        } finally {
            if (granted > 0 && release) nativeAllocationListener.unreserve(granted);
            if (!release) nativeDrainUnconfirmed.set(true);
        }
    }

    private byte[] protectedManifest(RuntimeCommand command,org.pangrova.protocol.v2.DatasetScanPartitionsRequest q)
            throws InvalidProtocolBufferException {
        var verifier=protectedManifestVerifier;
        boolean scalar=q.hasOrdinaryScalarManifest();
        boolean quality=q.hasQualityManifest();
        if(quality)org.pangrova.protocol.catalog.LanceQualityManifestContract.require(q,true);
        else if(scalar)org.pangrova.protocol.catalog.LanceScalarManifestContract.require(q,true);
        else org.pangrova.protocol.catalog.ProtectedLanceManifestContract.require(q,true);
        if((quality?qualityVerifier==null:scalar?scalarVerifier==null:verifier==null) || nativeAllocationListener==null || nativeDrainUnconfirmed.get())
            throw new SecurityException("Protected metadata requires the enrolled Worker and original Native memory owner");
        var fields=(quality||scalar)?null:verifier.apply(q);
        var scalarPin=scalar?scalarVerifier.apply(q):null;
        var qualityPin=quality?qualityVerifier.apply(q):null;
        if(quality && !q.getQualityManifest().getOriginalQualityPin().equals(qualityPin))throw new SecurityException("Foreign original quality metadata authority");
        if(scalar && !q.getOrdinaryScalarManifest().getOriginalScalarPin().equals(scalarPin))throw new SecurityException("Foreign scalar SQL metadata authority");
        long requested=Math.addExact(Math.multiplyExact(4L,q.getMetadataBudgetBytes()),1024L*1024L);
        long granted=nativeAllocationListener.reserve(requested);boolean release=true;
        try{
            if(granted!=requested)throw new org.pangrova.worker.exception.ControlAdmissionRejectedException();
            requireDeadline(q.getDeadlineEpochMs());release=false;
            byte[] raw=NativeRuntime.nativeCommand(0,command.toByteArray());
            var response=RuntimeCommandResponse.parseFrom(raw);
            release=response.getSuccess() || rejectedBeforeEntry(response);
            if(!response.getSuccess() || !response.getPayload().is(org.pangrova.protocol.v2.DatasetScanPartitionsResult.class))
                throw new IllegalStateException("Original protected metadata parser refused this source");
            var page=response.getPayload().unpack(org.pangrova.protocol.v2.DatasetScanPartitionsResult.class);
            if(quality){
                org.pangrova.protocol.catalog.LanceQualityManifestContract.fields(q,page);
                if(!qualityPin.equals(qualityVerifier.apply(q)))throw new SecurityException("Original quality source changed before settlement");
            }else if(scalar){
                org.pangrova.protocol.catalog.LanceScalarManifestContract.fields(q,page);
                if(!scalarPin.equals(scalarVerifier.apply(q)))throw new SecurityException("Scalar source changed before Worker settlement");
            }else{
                org.pangrova.protocol.catalog.ProtectedLanceManifestContract.page(q,page,fields);
                if(!fields.equals(verifier.apply(q)))throw new SecurityException("Protected source changed before Worker settlement");
            }
            return raw;
        }finally{
            if(release && granted>0)nativeAllocationListener.unreserve(granted);
            if(!release)nativeDrainUnconfirmed.set(true);
        }
    }

    /** Synchronous format-only parse under the original Catalog lease; never attach a provider storage binding. */
    private byte[] executeExternalObservation(RuntimeCommand command, long deadline)
            throws InvalidProtocolBufferException {
        var request = command.getPayload().unpack(LanceExternalManifestObservationRequest.class);
        long requested = LanceExternalManifestCodec.reservedBytes(request);
        if (nativeAllocationListener == null || nativeDrainUnconfirmed.get()) {
            throw new IllegalStateException("External observation requires a confirmed original Native memory owner");
        }
        long granted = nativeAllocationListener.reserve(requested);
        boolean release = true;
        try {
            if (granted != requested) throw new org.pangrova.worker.exception.ControlAdmissionRejectedException();
            requireDeadline(deadline);
            release = false;
            byte[] result = NativeRuntime.nativeCommand(0, command.toByteArray());
            requireNativeResponse(result, command);
            var response = RuntimeCommandResponse.parseFrom(result);
            release = response.getSuccess() || rejectedBeforeEntry(response);
            return result;
        } finally {
            if (granted > 0 && release) nativeAllocationListener.unreserve(granted);
            if (!release) nativeDrainUnconfirmed.set(true);
        }
    }

    /** The Native dispatcher rejected the command before it opened any SDK or provider owner. */
    private static boolean rejectedBeforeEntry(RuntimeCommandResponse response) {
        if (!response.hasError()) return false;
        return switch (response.getError().getCode()) {
            case "UNKNOWN_COMMAND_TYPE", "INVALID_DATASET_CONTROL_REQUEST", "DATASET_CONTROL_FAILED" -> true;
            default -> false;
        };
    }

    private static boolean planMemoryReleased(byte[] bytes) throws InvalidProtocolBufferException {
        var result = RuntimeCommandResponse.parseFrom(bytes);
        if (result.getSuccess()) {
            return result.getPayload().unpack(DatasetPlanPartitionReadResult.class).getSdkJoined();
        }
        // These exact outcomes are produced before open or after confirmed
        // drain by the existing Native control dispatcher. Never release on
        // an unknown command outcome or an unconfirmed SDK drain.
        return switch (result.getError().getCode()) {
            case "UNKNOWN_COMMAND_TYPE", "INVALID_DATASET_CONTROL_REQUEST", "DATASET_CONTROL_FAILED" -> true;
            default -> false;
        };
    }

    static void requireNativeResponse(byte[] bytes, RuntimeCommand command) {
        if (bytes.length == 0 || bytes.length > MAX_REQUEST_BYTES) {
            throw new IllegalStateException(
                    "Native metadata response exceeds its canonical envelope bound");
        }
        try {
            var result = RuntimeCommandResponse.parseFrom(bytes);
            if (!result.getSuccess()) {
                if (!result.hasError()) {
                    throw new IllegalStateException("Native command failed without error evidence");
                }
                return;
            }
            String expected = switch (command.getCommandType()) {
                case RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT ->
                    org.pangrova.protocol.v2.DatasetSchemaFingerprintResult
                                        .getDescriptor()
                                        .getFullName();
                case RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE ->
                    org.pangrova.protocol.v2.PrepareDistributedWriteResult
                                        .getDescriptor()
                                        .getFullName();
                case RUNTIME_COMMAND_TYPE_CLEANUP_SOURCE_OBJECTS ->
                    org.pangrova.protocol.v2.CleanupSourceObjectsResult.getDescriptor()
                                        .getFullName();
                case RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS ->
                    org.pangrova.protocol.v2.DatasetScanPartitionsResult.getDescriptor()
                                        .getFullName();
                case RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ ->
                    DatasetPlanPartitionReadResult.getDescriptor().getFullName();
                case RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE ->
                    org.pangrova.protocol.v2.PrepareRowDeleteResult.getDescriptor().getFullName();
                case RUNTIME_COMMAND_TYPE_PREPARE_SCHEMA_EVOLUTION ->
                    org.pangrova.protocol.v2.PrepareSchemaEvolutionResult.getDescriptor().getFullName();
                case RUNTIME_COMMAND_TYPE_OBSERVE_SCHEMA_MUTATION ->
                    ObserveSchemaMutationResult.getDescriptor().getFullName();
                case RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION ->
                    ObserveRowDeletionResult.getDescriptor().getFullName();
                case RUNTIME_COMMAND_TYPE_LANCE_EXTERNAL_MANIFEST_OBSERVE ->
                    LanceExternalManifestObservationResult.getDescriptor().getFullName();
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF ->
                    LanceBlobExtentProofResult.getDescriptor().getFullName();
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN -> LanceBlobPlanResult.getDescriptor().getFullName();
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ -> LanceBlobReadResult.getDescriptor().getFullName();
                default ->
                                throw new IllegalArgumentException(
                                        "Not a dataset control operation");
            };
            if (!result.getPayload().getTypeUrl().equals("type.googleapis.com/" + expected)) {
                throw new IllegalStateException(
                        "Native metadata response payload type differs from command");
            }
            switch (command.getCommandType()) {
                case RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS -> NativeRetainedManifestScan.requireResult(
                        command.getPayload().unpack(org.pangrova.protocol.v2.DatasetScanPartitionsRequest.class),
                        result);
                case RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ -> {
                    var request = command.getPayload().unpack(DatasetPlanPartitionReadRequest.class);
                    if (request.hasOriginalOssSelectedOwner()) {
                        NativeDatasetReadPlanCodec.decodeQualifiedOssSelected(request, result);
                    } else if (request.hasOriginalOssBlobOwner()) {
                        NativeDatasetReadPlanCodec.decodeQualifiedOssBlobField(request, result);
                    } else if (request.hasBlobFieldId()) {
                        NativeDatasetReadPlanCodec.decodeBlobField(request, result);
                    } else NativeDatasetReadPlanCodec.decode(request, result);
                }
                case RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT -> {
                    var schema = command.getPayload().unpack(DatasetSchemaFingerprintRequest.class);
                    var actual = result.getPayload().unpack(org.pangrova.protocol.v2.DatasetSchemaFingerprintResult.class);
                    if (schema.hasEventGenesis()) NativeRealtimeGenesisCodec.requireCandidate(schema, actual);
                    else if (actual.hasEventGenesis()) throw new IllegalStateException("Unrequested event metadata");
                }
                case RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE -> NativeDatasetMutationCodec.requireCandidate(
                        command.getPayload().unpack(org.pangrova.protocol.v2.PrepareRowDeleteRequest.class),
                        result.getPayload().unpack(org.pangrova.protocol.v2.PrepareRowDeleteResult.class));
                case RUNTIME_COMMAND_TYPE_PREPARE_SCHEMA_EVOLUTION -> NativeDatasetMutationCodec.requireCandidate(
                        command.getPayload().unpack(org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest.class),
                        result.getPayload().unpack(org.pangrova.protocol.v2.PrepareSchemaEvolutionResult.class));
                case RUNTIME_COMMAND_TYPE_OBSERVE_SCHEMA_MUTATION -> NativeSchemaMutationObservationCodec.requireResult(
                        command.getPayload().unpack(ObserveSchemaMutationRequest.class),
                        result.getPayload().unpack(ObserveSchemaMutationResult.class));
                case RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION -> NativeRowDeletionObservationCodec.requireResult(
                        command.getPayload().unpack(ObserveRowDeletionRequest.class),
                        result.getPayload().unpack(ObserveRowDeletionResult.class));
                case RUNTIME_COMMAND_TYPE_LANCE_EXTERNAL_MANIFEST_OBSERVE -> LanceExternalManifestCodec.requireResult(
                        command.getPayload().unpack(LanceExternalManifestObservationRequest.class),
                        result.getPayload().unpack(LanceExternalManifestObservationResult.class));
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF -> {
                    var request = command.getPayload().unpack(LanceBlobExtentProofRequest.class);
                    NativeLanceBlobCodec.requireExtentProofResult(request,
                            result.getPayload().unpack(LanceBlobExtentProofResult.class),
                            request.hasOriginalOssBlobTarget());
                }
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN -> NativeLanceBlobCodec.requirePlan(
                        command.getPayload().unpack(LanceBlobPlanRequest.class).getSelection(),
                        result.getPayload().unpack(LanceBlobPlanResult.class));
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ -> {
                    var request = command.getPayload().unpack(LanceBlobReadRequest.class);
                    var actual = result.getPayload().unpack(LanceBlobReadResult.class);
                    if (request.getSelection().getClosureProfileValue() == 2) {
                        NativeLanceBlobCodec.requireExtentResult(request, actual, request.hasOriginalOssBlobTarget());
                    } else if (request.hasOriginalOssBlobTarget()) {
                        NativeLanceBlobCodec.requireQualifiedOssResult(request, actual);
                    } else {
                        NativeLanceBlobCodec.requireResult(request, actual);
                    }
                }
                default -> { }
            }
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Malformed Native metadata response", malformed);
        }
    }

    private static RuntimeCommand parse(byte[] bytes) {
        try {
            return RuntimeCommand.parseFrom(bytes);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed canonical metadata command", malformed);
        }
    }

    private static void requireMetadataEnvelope(RuntimeCommand command) {
        if (!CanonicalProtocolIdentity.current().equals(command.getProtocol())
                || command.hasAttempt()) {
            throw new IllegalArgumentException(
                    "Metadata command must carry the canonical process protocol");
        }
        if (command.getWorkerLocalStorageBindingsCount() != 0) {
            throw new SecurityException(
                    "HTTP metadata control must not contain Worker-local storage settings");
        }
    }

    private static boolean isTypedBlobRead(RuntimeCommand command) throws InvalidProtocolBufferException {
        return switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF -> true;
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN -> command.getPayload().unpack(LanceBlobPlanRequest.class)
                    .getSelection().getClosureProfileValue() == 2;
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ -> command.getPayload().unpack(LanceBlobReadRequest.class)
                    .getSelection().getClosureProfileValue() == 2;
            default -> false;
        };
    }

    private Intent validate(RuntimeCommand command) throws InvalidProtocolBufferException {
        requireMetadataEnvelope(command);
        return switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT -> validateSchema(command);
            case RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE -> validatePrepare(command);
            case RUNTIME_COMMAND_TYPE_CLEANUP_SOURCE_OBJECTS -> validateCleanup(command);
            case RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS -> validateScan(command);
            case RUNTIME_COMMAND_TYPE_DATASET_PLAN_PARTITION_READ -> validatePlan(command);
            case RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE -> validatePrepareRowDelete(command);
            case RUNTIME_COMMAND_TYPE_PREPARE_SCHEMA_EVOLUTION -> validatePrepareSchemaEvolution(command);
            case RUNTIME_COMMAND_TYPE_OBSERVE_SCHEMA_MUTATION -> validateObserveSchemaMutation(command);
            case RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION -> validateObserveRowDeletion(command);
            case RUNTIME_COMMAND_TYPE_LANCE_EXTERNAL_MANIFEST_OBSERVE -> validateExternalObservation(command);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF -> validateBlobExtentProof(command);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN -> validateBlobPlan(command);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ -> validateBlobRead(command);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE, RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT -> validateBlobStage(command);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT -> validateBlobStage(command);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT, RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY -> validateBlobStageMember(command);
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE -> validateBlobCandidate(command);
            default ->
                    throw new IllegalArgumentException(
                            "Command is not a dataset metadata operation");
        };
    }

    private static Intent validateExternalObservation(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command, LanceExternalManifestObservationRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(LanceExternalManifestObservationRequest.class);
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        LanceExternalManifestCodec.requireRequest(request);
        return new Intent(request.getCatalog(), request.getSecurity(), Optional.empty(), request.getDeadlineEpochMs());
    }

    private Intent validateCleanup(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(
                command,
                org.pangrova.protocol.v2.CleanupSourceObjectsRequest.getDescriptor().getFullName());
        var request =
                command.getPayload()
                        .unpack(org.pangrova.protocol.v2.CleanupSourceObjectsRequest.class);
        if (!SourceCleanupCodec.isTyped(request)) {
            throw new IllegalArgumentException("Source cleanup requires the original typed byte receipt");
        }
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        if (request.getExecutionId().isBlank()
                || !Sha256Digests.isSha256Hex(request.getCommitFingerprint())
                || !request.getCleanupId().matches("[0-9a-f]{32}")
                || request.getDatasetUri().isBlank()
                || request.getObjectsCount() < 1
                || request.getObjectsCount() > 512) {
            throw new IllegalArgumentException(
                    "Source cleanup requires an exact bounded authoritative batch");
        }
        requireScanDigest(request.getObjectsSha256());
        SourceCleanupCodec.decodeExact(request);
        return new Intent(
                request.getCatalog(),
                request.getSecurity(),
                Optional.empty(),
                request.getDeadlineEpochMs());
    }

    private static Intent validateScan(RuntimeCommand command)
            throws InvalidProtocolBufferException {
        requirePayload(
                command,
                org.pangrova.protocol.v2.DatasetScanPartitionsRequest.getDescriptor()
                        .getFullName());
        var request =
                command.getPayload()
                        .unpack(org.pangrova.protocol.v2.DatasetScanPartitionsRequest.class);
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        if (request.getVersion() <= 0
                || request.getDatasetUri().isBlank()
                || request.getPageSize() < 1
                || request.getPageSize() > 256
                || (request.getHasCursor() && request.getAfterPartitionId() < 0)) {
            throw new IllegalArgumentException(
                    "Dataset scan requires a bounded exact manifest partition page");
        }
        requireScanDigest(request.getPhysicalSchemaSha256());
        if (!request.hasAcceptedSnapshot()) {
            throw new IllegalArgumentException("Dataset scan requires accepted membership");
        }
        var reference =
                org.pangrova.protocol.source.SourceSnapshotCodec.decode(
                        request.getAcceptedSnapshot(), request.getCatalog());
        if (!reference.tenant().equals(request.getSecurity().getTenantId())
                || reference.version() != request.getVersion()
                || !reference.datasetUri().equals(request.getDatasetUri())
                || !request.getAcceptedSnapshot()
                        .getPhysicalSchemaSha256()
                        .equals(request.getPhysicalSchemaSha256())) {
            throw new IllegalArgumentException("Dataset scan differs from its accepted identity");
        }
        NativeRetainedManifestScan.requireMode(request, reference);
        return new Intent(
                request.getCatalog(),
                request.getSecurity(),
                Optional.empty(),
                request.getDeadlineEpochMs());
    }

    private static Intent validatePlan(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command, DatasetPlanPartitionReadRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(DatasetPlanPartitionReadRequest.class);
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        NativeDatasetReadPlanCodec.requireRequest(request);
        return new Intent(request.getCatalog(), request.getSecurity(), Optional.empty(), request.getDeadlineEpochMs());
    }

    private static void requireScanDigest(org.pangrova.protocol.v2.Checksum value) {
        if (value.getAlgorithm() != org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256
                || value.getDigest().size() != 32) {
            throw new IllegalArgumentException(
                    "Dataset scan requires an exact physical schema SHA-256");
        }
    }

    private static Intent validateSchema(RuntimeCommand command)
            throws InvalidProtocolBufferException {
        requirePayload(command, DatasetSchemaFingerprintRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(DatasetSchemaFingerprintRequest.class);
        requireDeadline(request.getDeadlineEpochMs());
        if (!request.hasSchema()
                || request.getSchema().getNamesCount() == 0
                || request.getSchema().getNamesCount() > MAX_SCHEMA_NAMES
                || !request.getSchema().hasStruct()
                || request.getColumnTypesCount()
                        != request.getSchema().getStruct().getTypesCount()) {
            throw new IllegalArgumentException(
                    "Schema fingerprint requires bounded ordered column types");
        }
        if (request.getManagedBlobColumnsCount() > 0) {
            if (!request.getIncludeInputArrowSchema()
                    || request.getManagedBlobColumnsCount() > request.getColumnTypesCount()) {
                throw new IllegalArgumentException("Managed Blob fields require bounded schema observation");
            }
            var seen = new HashSet<String>();
            for (var name : request.getManagedBlobColumnsList()) {
                if (name.isBlank() || name.length() > MAX_MANAGED_BLOB_COLUMN_LENGTH
                        || name.indexOf(0) >= 0 || !seen.add(name)) {
                    throw new IllegalArgumentException("Managed Blob observation requires distinct explicit fields");
                }
            }
        }
        requireCatalog(request.getCatalog());
        return new Intent(
                request.getCatalog(),
                request.getSecurity(),
                Optional.empty(),
                request.getDeadlineEpochMs());
    }

    private Intent validatePrepare(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command, PrepareDistributedWriteRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(PrepareDistributedWriteRequest.class);
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
        requireIntentOwner(request);
        requireDeadline(request.getDeadlineEpochMs());
        if (!request.getInvocationId().matches("[0-9a-f]{32}")) {
            throw new IllegalArgumentException("Preparation requires its durable invocation nonce");
        }
        if (!Sha256Digests.isSha256Hex(request.getCommitFingerprint())) {
            throw new IllegalArgumentException("Publication requires an exact commit fingerprint");
        }
        if (!request.getOutputBinding().hasLance()) {
            throw new IllegalArgumentException(
                    "Publication requires connector-owned Native allocation");
        }
        requireReservation(request);
        validateFragments(request);
        CatalogExecutionBinding catalog = request.getOutputBinding().getLance().getCatalog();
        requireCatalog(catalog);
        return new Intent(
                catalog,
                request.getSecurity(),
                Optional.of(request.getOutputBinding()),
                request.getDeadlineEpochMs());
    }

    private Intent validatePrepareRowDelete(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command,
                org.pangrova.protocol.v2.PrepareRowDeleteRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(
                org.pangrova.protocol.v2.PrepareRowDeleteRequest.class);
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        NativeDatasetMutationCodec.requireRequest(request);
        return new Intent(
                request.getCatalog(),
                request.getSecurity(),
                Optional.empty(),
                request.getDeadlineEpochMs());
    }

    private Intent validatePrepareSchemaEvolution(RuntimeCommand command)
            throws InvalidProtocolBufferException {
        requirePayload(command,
                org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(
                org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest.class);
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        NativeDatasetMutationCodec.requireRequest(request);
        return new Intent(
                request.getCatalog(),
                request.getSecurity(),
                Optional.empty(),
                request.getDeadlineEpochMs());
    }

    private Intent validateObserveSchemaMutation(RuntimeCommand command)
            throws InvalidProtocolBufferException {
        requirePayload(command, ObserveSchemaMutationRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(ObserveSchemaMutationRequest.class);
        var preparation = request.getPreparation();
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(preparation.getExecutionId(), request.getExecutionOwner());
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(preparation.getCatalog());
        NativeSchemaMutationObservationCodec.requireRequest(request);
        return new Intent(preparation.getCatalog(), preparation.getSecurity(), Optional.empty(),
                request.getDeadlineEpochMs());
    }

    private Intent validateObserveRowDeletion(RuntimeCommand command)
            throws InvalidProtocolBufferException {
        requirePayload(command, ObserveRowDeletionRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(ObserveRowDeletionRequest.class);
        var preparation = request.getPreparation();
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(preparation.getExecutionId(), request.getExecutionOwner());
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(preparation.getCatalog());
        NativeRowDeletionObservationCodec.requireRequest(request);
        return new Intent(preparation.getCatalog(), preparation.getSecurity(), Optional.empty(),
                request.getDeadlineEpochMs());
    }

    private Intent validateBlobExtentProof(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command, LanceBlobExtentProofRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(LanceBlobExtentProofRequest.class);
        NativeLanceBlobCodec.requireExtentProofRequest(request, false);
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        return new Intent(request.getCatalog(), request.getSecurity(), Optional.empty(), request.getDeadlineEpochMs());
    }

    private Intent validateBlobPlan(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command, LanceBlobPlanRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(LanceBlobPlanRequest.class);
        if (request.getSelection().getClosureProfileValue() == 2) {
            NativeLanceBlobCodec.requireExtentPlanRequest(request, false);
        } else {
            NativeLanceBlobCodec.requireRequest(request);
        }
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        return new Intent(request.getCatalog(), request.getSecurity(), Optional.empty(), request.getDeadlineEpochMs());
    }

    private Intent validateBlobRead(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command, LanceBlobReadRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(LanceBlobReadRequest.class);
        if (request.getSelection().getClosureProfileValue() == 2) {
            NativeLanceBlobCodec.requireExtentReadRequest(request, false);
        } else {
            NativeLanceBlobCodec.requireRequest(request);
        }
        tasks.verifyControlEpochForAdmission(request.getControlEpoch());
        tasks.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        return new Intent(request.getCatalog(), request.getSecurity(), Optional.empty(), request.getDeadlineEpochMs());
    }

    private static Intent validateBlobStage(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command, LanceBlobStageControlRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(LanceBlobStageControlRequest.class);
        LanceBlobStageControlCodec.requireRequest(command.getCommandType(), request);
        requireDeadline(request.getDeadlineEpochMs());
        requireCatalog(request.getCatalog());
        return new Intent(request.getCatalog(), request.getSecurity(), Optional.empty(), request.getDeadlineEpochMs());
    }

    private static Intent validateBlobStageMember(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command, LanceBlobStageMemberRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(LanceBlobStageMemberRequest.class);
        LanceBlobStageMemberCodec.requireRequest(command.getCommandType(), request);
        var stage = request.getStage();
        requireDeadline(stage.getDeadlineEpochMs());
        requireCatalog(stage.getCatalog());
        return new Intent(stage.getCatalog(), stage.getSecurity(), Optional.empty(), stage.getDeadlineEpochMs());
    }

    private static Intent validateBlobCandidate(RuntimeCommand command) throws InvalidProtocolBufferException {
        requirePayload(command, LanceBlobCandidateObserveRequest.getDescriptor().getFullName());
        var request = command.getPayload().unpack(LanceBlobCandidateObserveRequest.class);
        LanceBlobCandidateCodec.requireRequest(request);
        var stage = request.getStage();
        requireDeadline(stage.getDeadlineEpochMs());
        requireCatalog(stage.getCatalog());
        return new Intent(stage.getCatalog(), stage.getSecurity(), Optional.empty(), stage.getDeadlineEpochMs());
    }

    private static void requireIntentOwner(PrepareDistributedWriteRequest request) {
        var intent = request.getIntentExecutionOwner();
        var authority = request.getExecutionOwner();
        if (!request.hasIntentExecutionOwner()
                || intent.getFencingToken() <= 0
                || intent.getOwnerId().isBlank()
                || intent.getOwnerIncarnation().isBlank()
                || authority.getFencingToken() < intent.getFencingToken()
                || (authority.getFencingToken() == intent.getFencingToken()
                        && !authority.equals(intent))) {
            throw new IllegalArgumentException(
                    "Publication intent owner differs from immutable winner provenance");
        }
    }

    private static void requireReservation(PrepareDistributedWriteRequest request) {
        var reservation = request.getReservation();
        var binding = request.getOutputBinding().getLance();
        requireReservedIdentityAndCursor(request);
        if (binding.hasBaseSnapshot()) {
            var base =
                    org.pangrova.protocol.source.SourceSnapshotCodec.decode(
                            binding.getBaseSnapshot(), binding.getCatalog());
            if (!base.tenant().equals(reservation.getTenantId())
                    || !base.tableId().equals(reservation.getTableId())
                    || base.generation() != reservation.getTableGeneration()
                    || base.version() != binding.getExpectedReadVersion()
                    || !base.datasetUri().equals(binding.getDatasetUri())
                    || !binding.getBaseSnapshot()
                            .getPhysicalSchemaSha256()
                            .equals(binding.getSchemaFenceSha256())) {
                throw new IllegalArgumentException(
                        "Preparation accepted base differs from reserved table");
            }
        }
    }

    private static void requireReservedIdentityAndCursor(PrepareDistributedWriteRequest request) {
        var reservation = request.getReservation();
        var binding = request.getOutputBinding().getLance();
        if (!request.hasReservation()
                || reservation.getTableId().isBlank()
                || reservation.getTableGeneration() <= 0
                || !reservation.getTenantId().equals(request.getSecurity().getTenantId())
                || !reservation
                        .getManifestRelativePath()
                        .equals(
                                "_pangrova/prepared/"
                                        + request.getCommitFingerprint()
                                        + ".manifest")
                || reservation.hasBaseSnapshot() != binding.hasBaseSnapshot()
                || (binding.getExpectedReadVersion() == 0) != !binding.hasBaseSnapshot()
                || (binding.hasBaseSnapshot()
                        && !reservation.getBaseSnapshot().equals(binding.getBaseSnapshot()))
                || !validObjectPageCursor(request)) {
            throw new IllegalArgumentException(
                    "Preparation differs from reserved identity, accepted base or page cursor");
        }
    }

    private static boolean validObjectPageCursor(PrepareDistributedWriteRequest request) {
        return request.getObjectPageSize() == 512
                && request.getObjectPageIndex() >= 0
                && request.getObjectPageIndex() < MAX_OBJECT_PAGES
                && ((request.getObjectPageIndex() == 0) == request.getAfterObjectPath().isEmpty());
    }

    private static void validateFragments(PrepareDistributedWriteRequest request) {
        if (request.getFragmentsCount() == 0 || request.getFragmentsCount() > MAX_FRAGMENTS) {
            throw new IllegalArgumentException(
                    "Publication requires bounded nonempty winner metadata");
        }
        var workUnits = new HashSet<String>();
        for (var fragment : request.getFragmentsList()) {
            var attempt = fragment.getTaskAttempt();
            requireWinnerProvenance(request, attempt);
            if (fragment.getCommitMetadata().isEmpty()
                    || !ProtocolChecksums.sha256(fragment.getCommitMetadata().toByteArray())
                            .equals(fragment.getSha256())
                    || !workUnits.add(attempt.getStageId() + ":" + attempt.getPartitionId())) {
                throw new IllegalArgumentException(
                        "Winner metadata identity/checksum differs from publication");
            }
            // Validates the complete owner/control/plan/attempt fence; recovery may
            // intentionally carry winners from an earlier execution owner.
            org.pangrova.protocol.catalog.NativeWriteBinder.attemptPrefix("control-validation", attempt);
        }
    }

    private static void requireWinnerProvenance(
            PrepareDistributedWriteRequest request,
            org.pangrova.protocol.v2.TaskAttemptId attempt) {
        if (!request.getExecutionId().equals(attempt.getQueryOrJobId())
                || !attempt.getExecutionOwner().equals(request.getIntentExecutionOwner())
                || attempt.getControlEpoch() <= 0
                || attempt.getControlEpoch() > request.getControlEpoch()) {
            throw new IllegalArgumentException(
                    "Winner provenance differs from original publication intent");
        }
    }

    private static void requireCatalog(CatalogExecutionBinding catalog) {
        if (catalog.getCatalogName().isBlank()
                || catalog.getConnectorProvider().isBlank()
                || catalog.getCatalogIncarnationId().isBlank()
                || catalog.getCatalogRevision() <= 0
                || catalog.getConfigurationFingerprint().getAlgorithm()
                        != org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256
                || catalog.getConfigurationFingerprint().getDigest().size() != 32) {
            throw new IllegalArgumentException(
                    "Native dataset control requires exact catalog deployment");
        }
    }

    private static void requirePayload(RuntimeCommand command, String name) {
        if (!command.getPayload().getTypeUrl().equals("type.googleapis.com/" + name)) {
            throw new IllegalArgumentException(
                    "Native dataset control payload type is not canonical");
        }
    }

    private static void requireDeadline(long deadline) {
        if (deadline <= 0 || deadline <= System.currentTimeMillis()) {
            throw new ControlDeadlineExceededException();
        }
    }

    @Override
    public void close() {
        admission.close();
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null,
                org.pangrova.common.lifecycle.ResourceCloser.present(
                        realtimeHistory, NativeRealtimeHistoryControl::close),
                org.pangrova.common.lifecycle.ResourceCloser.present(realtimeEvents, NativeRealtimeEventControl::close),
                org.pangrova.common.lifecycle.ResourceCloser.present(scalarRead, NativeScalarIndexReadControl::close),
                org.pangrova.common.lifecycle.ResourceCloser.present(officialRead,
                        NativeOfficialIndexReadControl::close),
                org.pangrova.common.lifecycle.ResourceCloser.present(officialIndex, NativeOfficialIndexControl::close),
                org.pangrova.common.lifecycle.ResourceCloser.present(scalarIndex, NativeScalarIndexControl::close),
                org.pangrova.common.lifecycle.ResourceCloser.present(ordinaryPublication,
                        OrdinaryPublicationControl::close), blobStages::close);
    }

    private record Intent(
            CatalogExecutionBinding catalog,
            SecurityContext security,
            Optional<WriteOutputBinding> output,
            long deadline) {}
}
