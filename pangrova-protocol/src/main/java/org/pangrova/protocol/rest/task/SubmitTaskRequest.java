package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;

import org.pangrova.protocol.http.CopyTaskScope;
import org.pangrova.protocol.http.CopyTaskSubmission;
import org.pangrova.protocol.http.CopyTaskTicket;
import org.pangrova.protocol.http.TaskSubmission;
import org.pangrova.protocol.rest.copy.CopySourceReadHttp;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.InputStream;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Authenticated REST transport envelope for one canonical Native task request.
 *
 * <p>The canonical v2 {@link TaskRequest} remains the sole Native task contract.
 * The optional COPY bearer ticket travels only in this private HTTP envelope;
 * its nonce must never be serialized into the Native-visible protobuf.</p>
 */
public final class SubmitTaskRequest {

    public static final String MEDIA_TYPE = "application/x-protobuf";

    /** Maximum encoded task body admitted by the Worker HTTP control endpoint. */
    public static final int MAX_HTTP_BODY_BYTES = 128 * 1024 * 1024;

    /** A reserved prefix outside the length range of a framed table-free tenant. */
    public static final ByteString PAIMON_READ_PREFIX =
            ByteString.copyFrom(new byte[] {(byte) 0xff, 'P', 'R', 'D'});
    public static boolean isPaimonWrite(ByteString approval) {
        return approval.startsWith(PAIMON_WRITE_PREFIX)
                || org.pangrova.protocol.catalog.PaimonMutationTaskContract.marked(approval);
    }

    public static boolean isPaimonRead(ByteString approval) {
        return approval.startsWith(PAIMON_READ_PREFIX)
                || approval.startsWith(org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.MARKER)
                || approval.startsWith(org.pangrova.protocol.catalog.PaimonQualityTaskContract.MARKER);
    }

    public static final ByteString ORDINARY_LANCE_SCALAR_PREFIX=org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.MARKER;
    public static final ByteString GENERATION_PREFIX = org.pangrova.protocol.catalog.GenerationTaskContract.MARKER;
    public static final ByteString DATASET_SNAPSHOT_SCAN_PREFIX=org.pangrova.protocol.catalog.DatasetSnapshotScanTask.MARKER;
    public static final ByteString DATASET_BLOB_FLIGHT_PREFIX=org.pangrova.protocol.catalog.DatasetBlobFlightTask.MARKER;
    public static final ByteString PROTECTED_LANCE_READ_PREFIX=org.pangrova.protocol.catalog.ProtectedLanceTaskContract.MARKER;
    public static final ByteString EXTERNAL_LANCE_READ_PREFIX =
            ByteString.copyFrom(new byte[] {(byte) 0xff, 'L', 'X', 'R'});
    public static final ByteString PROJECTION_PREFIX = ByteString.copyFrom(new byte[] {(byte) 0xff, 'I', 'P', 'R'});
    public static final ByteString NATIVE_TEXT_PREFIX = ByteString.copyFrom(new byte[]{(byte)255,'I','T','X'});
    public static final ByteString NATIVE_ANN_PREFIX = ByteString.copyFrom(new byte[] {(byte) 0xff, 'I', 'A', 'N'});
    public static final ByteString ICEBERG_SCALAR_PREFIX = ByteString.copyFrom(new byte[] {(byte) 0xff, 'I', 'S', 'C'});

    /** Two disjoint signed purposes use the existing managed Iceberg read transport. */
    public static boolean isIcebergRead(ByteString approval) {
        return approval.startsWith(PROJECTION_PREFIX) || approval.startsWith(ICEBERG_READ_PREFIX) || approval.startsWith(ICEBERG_SCALAR_PREFIX) || approval.startsWith(NATIVE_ANN_PREFIX) || approval.startsWith(NATIVE_TEXT_PREFIX);
    }

    public static final ByteString ICEBERG_READ_PREFIX = ByteString.copyFrom(new byte[] {(byte) 0xff, 'I', 'C', 'E'});
    public static final ByteString EMBEDDING_PREFIX = ByteString.copyFrom(new byte[] {(byte) 0xff, 'E', 'M', 'B'});
    public static final ByteString QUALITY_READ_PREFIX = ByteString.copyFrom(new byte[] {(byte) 0xff, 'Q', 'U', 'A'});
    public static final ByteString ICEBERG_WRITE_PREFIX = ByteString.copyFrom(new byte[] {(byte) 0xff, 'I', 'W', 'R'});
    public static final ByteString MATERIALIZATION_READER_PREFIX =
            org.pangrova.protocol.catalog.MaterializationReaderTaskContract.MARKER;
    public static final ByteString MATERIALIZATION_PREFIX =
            ByteString.copyFrom(new byte[] {(byte) 0xff, 'M', 'A', 'T'});
    public static final ByteString REMOTE_SHUFFLE_PREFIX =
            ByteString.copyFrom(new byte[] {(byte) 0xff, 'S', 'H', 'F'});
    public static final ByteString LANCE_ORDINARY_PREFIX =
            ByteString.copyFrom(new byte[] {(byte) 0xff, 'L', 'O', 'R'});
    public static final ByteString ICEBERG_CDC_PREFIX =
            ByteString.copyFrom(new byte[] {(byte) 0xff, 'C', 'D', 'C'});
    public static final ByteString REALTIME_EVENT_PREFIX =
            ByteString.copyFrom(new byte[] {(byte) 0xff, 'E', 'V', 'T'});
    public static final ByteString PAIMON_WRITE_PREFIX = ByteString.copyFrom(new byte[] {(byte) 0xff, 'P', 'W', 'R'});
    private static final int SHA256_BYTES = 32;
    public static final int MAX_READ_APPROVAL_BYTES = 3072;
    public static final int MAX_WRITE_APPROVAL_BYTES = 3072;

    private final TaskRequest taskRequest;
    private final CopySourceReadHttp.RedeemRequest copySourceRead;
    private final ByteString copyTaskBytes;
    private final ByteString taskApproval;

    private SubmitTaskRequest(TaskRequest taskRequest, ByteString copyTaskBytes,
                              CopySourceReadHttp.RedeemRequest copySourceRead) {
        this(taskRequest, copyTaskBytes, copySourceRead, ByteString.EMPTY);
    }

    private SubmitTaskRequest(TaskRequest taskRequest, ByteString copyTaskBytes,
            CopySourceReadHttp.RedeemRequest copySourceRead, ByteString approval) {
        this.taskApproval = approval;
        this.taskRequest = Objects.requireNonNull(taskRequest, "taskRequest must not be null");
        if (taskRequest.getSplitsList().stream().anyMatch(s -> s.getFileDetail().getScanPartition().hasProtectedLanceScalarRead() || s.getFileDetail().getScanPartition().hasOrdinaryLanceScalarRead() || s.getFileDetail().getScanPartition().hasLanceQualityRead())) {
            throw new SecurityException("Protected Lance physical sources are private to the selected Worker");
        }
        if (taskRequest.getSerializedSize() == 0) {
            throw new IllegalArgumentException("Canonical TaskRequest must not be empty");
        }
        this.copyTaskBytes = copyTaskBytes;
        this.copySourceRead = copySourceRead;
        requireCopySourceBinding();
    }

    /** Parses the sole task submission wire format. COPY keeps the exact embedded task bytes. */
    public static SubmitTaskRequest decode(byte[] body) throws InvalidProtocolBufferException {
        return decodeEnvelope(TaskSubmission.parseFrom(body));
    }

    /** Parses the submission directly from a request body with transport limits already applied. */
    public static SubmitTaskRequest decode(InputStream body) throws InvalidProtocolBufferException {
        return decodeEnvelope(TaskSubmission.parser().parseFrom(body));
    }

    private static SubmitTaskRequest decodeEnvelope(TaskSubmission envelope) throws InvalidProtocolBufferException {
        if (!envelope.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Unexpected fields in task submission");
        }
        var approval = envelope.getTableFreeApproval();
        if (approval.startsWith(GENERATION_PREFIX) || approval.startsWith(ORDINARY_LANCE_SCALAR_PREFIX) || approval.startsWith(DATASET_SNAPSHOT_SCAN_PREFIX) || approval.startsWith(DATASET_BLOB_FLIGHT_PREFIX)
                || approval.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER) || approval.startsWith(PROTECTED_LANCE_READ_PREFIX) || approval.startsWith(LANCE_ORDINARY_PREFIX) || approval.startsWith(REMOTE_SHUFFLE_PREFIX)
                || approval.startsWith(ICEBERG_CDC_PREFIX)
                || org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval) || approval.startsWith(MATERIALIZATION_READER_PREFIX)
                || approval.startsWith(REALTIME_EVENT_PREFIX)
                || isPaimonRead(approval)
                || approval.startsWith(EMBEDDING_PREFIX) || approval.startsWith(EXTERNAL_LANCE_READ_PREFIX)
                || isIcebergRead(approval) || approval.startsWith(QUALITY_READ_PREFIX)
                || approval.startsWith(ICEBERG_WRITE_PREFIX) || isPaimonWrite(approval)) {
            throw new IllegalArgumentException("Conflicting task admission purposes");
        }
        approval = exclusive(approval, envelope.getIcebergReadApproval(),
                envelope.getIcebergReadApproval().startsWith(PROJECTION_PREFIX) ? PROJECTION_PREFIX
                        : envelope.getIcebergReadApproval().startsWith(NATIVE_TEXT_PREFIX) ? NATIVE_TEXT_PREFIX
                        : envelope.getIcebergReadApproval().startsWith(NATIVE_ANN_PREFIX) ? NATIVE_ANN_PREFIX
                        : envelope.getIcebergReadApproval().startsWith(ICEBERG_SCALAR_PREFIX) ? ICEBERG_SCALAR_PREFIX : ICEBERG_READ_PREFIX);
        approval = exclusive(approval, envelope.getQualityReadApproval(), QUALITY_READ_PREFIX);
        approval = exclusive(approval,envelope.getMaterializationApproval(),
                envelope.getMaterializationApproval().startsWith(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER)
                        ? org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER
                        : envelope.getMaterializationApproval().startsWith(org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.MARKER)
                                ? org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.MARKER
                        : envelope.getMaterializationApproval().startsWith(org.pangrova.protocol.catalog.MaterializationTaskContract.DEPENDENCY_MARKER)
                                ? org.pangrova.protocol.catalog.MaterializationTaskContract.DEPENDENCY_MARKER
                                : envelope.getMaterializationApproval().startsWith(org.pangrova.protocol.catalog.MaterializationTaskContract.NATIVE_MARKER)
                                  ? org.pangrova.protocol.catalog.MaterializationTaskContract.NATIVE_MARKER : MATERIALIZATION_PREFIX);
        approval = exclusive(approval, envelope.getMaterializationReaderApproval(), MATERIALIZATION_READER_PREFIX);
        approval = exclusive(approval, envelope.getIcebergWriteApproval(), ICEBERG_WRITE_PREFIX);
        approval = exclusive(approval, envelope.getRemoteShuffleApproval(), REMOTE_SHUFFLE_PREFIX);
        approval = exclusive(approval, envelope.getLanceOrdinaryApproval(), LANCE_ORDINARY_PREFIX);
        approval = exclusive(approval, envelope.getIcebergCdcApproval(), ICEBERG_CDC_PREFIX);
        approval = exclusive(approval, envelope.getRealtimeEventApproval(), REALTIME_EVENT_PREFIX);
        approval = exclusive(approval, envelope.getPaimonReadApproval(),
                envelope.getPaimonReadApproval().startsWith(org.pangrova.protocol.catalog.PaimonQualityTaskContract.MARKER)
                        ? org.pangrova.protocol.catalog.PaimonQualityTaskContract.MARKER
                        : envelope.getPaimonReadApproval().startsWith(org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.MARKER)
                            ? org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.MARKER : PAIMON_READ_PREFIX);
        approval = exclusive(approval, envelope.getPaimonWriteApproval(), envelope.getPaimonWriteApproval().startsWith(
                org.pangrova.protocol.catalog.PaimonMutationTaskContract.MARKER)
                ? org.pangrova.protocol.catalog.PaimonMutationTaskContract.MARKER : envelope.getPaimonWriteApproval().startsWith(org.pangrova.protocol.catalog.PaimonMutationTaskContract.MERGE_MARKER)
                    ? org.pangrova.protocol.catalog.PaimonMutationTaskContract.MERGE_MARKER : PAIMON_WRITE_PREFIX);
        approval = exclusive(approval, envelope.getLanceQualityApproval(), org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER);
        approval = exclusive(approval, envelope.getOrdinaryLanceScalarApproval(), ORDINARY_LANCE_SCALAR_PREFIX);
        if(envelope.hasTask() && org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.candidate(envelope.getTask())
                && !approval.startsWith(ORDINARY_LANCE_SCALAR_PREFIX))throw new IllegalArgumentException("Original scalar SQL approval is required");
        approval = exclusive(approval, envelope.getDatasetBlobFlightApproval(), DATASET_BLOB_FLIGHT_PREFIX);
        approval = exclusive(approval, envelope.getGenerationApproval(), GENERATION_PREFIX);
        approval = exclusive(approval, envelope.getDatasetSnapshotScanApproval(), DATASET_SNAPSHOT_SCAN_PREFIX);
        if(envelope.hasTask() && org.pangrova.protocol.catalog.DatasetBlobFlightTask.candidate(envelope.getTask())
                && !approval.startsWith(DATASET_BLOB_FLIGHT_PREFIX))throw new IllegalArgumentException("Missing exact original Dataset Flight task approval");
        approval = exclusive(approval, envelope.getProtectedLanceReadApproval(), PROTECTED_LANCE_READ_PREFIX);
        if(envelope.hasTask() && org.pangrova.protocol.catalog.ProtectedLanceTaskContract.candidate(envelope.getTask())
                && !approval.startsWith(PROTECTED_LANCE_READ_PREFIX))throw new IllegalArgumentException("Original protected SQL approval is required");
        approval = exclusive(approval, envelope.getExternalLanceReadApproval(), EXTERNAL_LANCE_READ_PREFIX);
        approval = exclusive(approval, envelope.getEmbeddingApproval(), EMBEDDING_PREFIX);
        if (!approval.isEmpty()) {
            if (!envelope.hasTask()) throw new IllegalArgumentException("Approval requires an ordinary task");
            requireApprovalPurpose(envelope.getTask(), approval);
        }
        return switch (envelope.getPayloadCase()) {
            case TASK -> new SubmitTaskRequest(envelope.getTask(), null, null, approval);
            case COPY -> decodeCopy(envelope.getCopy());
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Task submission payload is required");
        };
    }

    private static ByteString exclusive(ByteString current, ByteString evidence, ByteString prefix) {
        if (evidence.isEmpty()) return current;
        if (!current.isEmpty() || !evidence.startsWith(prefix)) {
            throw new IllegalArgumentException("Conflicting task admission purposes");
        }
        return evidence;
    }

    private static SubmitTaskRequest decodeCopy(CopyTaskSubmission copy) throws InvalidProtocolBufferException {
        var ticket = copy.getTicket();
        var scope = ticket.getScope();
        if (!copy.hasTicket() || !ticket.hasScope() || ticket.getNonce().isBlank()
                || !copy.getUnknownFields().asMap().isEmpty()
                || !ticket.getUnknownFields().asMap().isEmpty()
                || !scope.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Invalid private COPY task ticket");
        }
        var source = new CopySourceReadHttp.Scope(scope.getTenantId(), scope.getPrincipal(), scope.getProfileName(),
                scope.getProfileIncarnationId(), scope.getProfileRevision(), scope.getCanonicalSourceUrl(),
                scope.getManagedStorageRootUri(), scope.getManagedBackendIdentitySha256(), scope.getExecutionId(),
                scope.getStagingAttemptId(), scope.getOwnerId(), scope.getOwnerIncarnation(), scope.getControlEpoch(),
                scope.getOwnerFencingToken(), scope.getDeadlineEpochMs());
        var bytes = copy.getCanonicalTask();
        return new SubmitTaskRequest(TaskRequest.parseFrom(bytes), bytes,
                new CopySourceReadHttp.RedeemRequest(ticket.getNonce(), source));
    }

    /** Wraps a fully built canonical task request for REST transport. */
    public static SubmitTaskRequest from(TaskRequest taskRequest) {
        return new SubmitTaskRequest(taskRequest, null, null);
    }

    /** Wraps a fully bound COPY task and its separate private admission ticket. */
    public static SubmitTaskRequest from(TaskRequest taskRequest,
                                         CopySourceReadHttp.RedeemRequest copySourceRead) {
        Objects.requireNonNull(copySourceRead, "copySourceRead must not be null");
        return new SubmitTaskRequest(taskRequest, taskRequest.toByteString(), copySourceRead);
    }

    /** Preserves a private ticket only if all canonical bytes are already final. */
    public SubmitTaskRequest withBoundTask(TaskRequest bound) {
        Objects.requireNonNull(bound, "bound");
        if (taskRequest == bound) {
            return this;
        }
        if (!taskApproval.isEmpty()) {
            throw new IllegalArgumentException("Cannot rebind a task after approval");
        }
        if (copySourceRead == null) {
            return from(bound);
        }
        if (!copyTaskBytes.equals(bound.toByteString())) {
            throw new IllegalArgumentException(
                    "COPY ticket must be issued after final task identity and output binding");
        }
        return this;
    }

    /** Serializes the task once into the HTTP body. */
    public byte[] encode() {
        return encode(taskApproval);
    }

    public ByteString taskApproval() {
        return taskApproval;
    }

    private static void requireApprovalPurpose(TaskRequest task, ByteString approval) {
        if (approval.startsWith(GENERATION_PREFIX) != org.pangrova.protocol.catalog.GenerationTaskContract.candidate(task)) {
            throw new IllegalArgumentException("Generation approval purpose mismatch");
        }
        if (approval.startsWith(GENERATION_PREFIX)) {
            org.pangrova.protocol.catalog.GenerationTaskContract.output(task);
            return;
        }
        if(approval.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER)
                !=org.pangrova.protocol.catalog.LanceQualityTaskContract.candidate(task))throw new IllegalArgumentException("Lance quality purpose mismatch");
        if(approval.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER)){
            org.pangrova.protocol.catalog.LanceQualityTaskContract.require(task,approval);return;
        }

        if(approval.startsWith(ORDINARY_LANCE_SCALAR_PREFIX)!=org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.candidate(task))
            throw new IllegalArgumentException("Ordinary Lance scalar purpose mismatch");
        if(approval.startsWith(ORDINARY_LANCE_SCALAR_PREFIX)){org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.require(task,approval);return;}
        if(approval.startsWith(DATASET_BLOB_FLIGHT_PREFIX)!=org.pangrova.protocol.catalog.DatasetBlobFlightTask.candidate(task))
            throw new IllegalArgumentException("Different Dataset Flight task purpose");
        if(approval.startsWith(DATASET_SNAPSHOT_SCAN_PREFIX)){
            org.pangrova.protocol.catalog.DatasetSnapshotScanTask.require(task,approval);return;
        }
        if(approval.startsWith(DATASET_BLOB_FLIGHT_PREFIX)){
            org.pangrova.protocol.catalog.DatasetBlobFlightTask.require(task,approval);return;
        }
        if(approval.startsWith(PROTECTED_LANCE_READ_PREFIX)!=org.pangrova.protocol.catalog.ProtectedLanceTaskContract.candidate(task))
            throw new IllegalArgumentException("Protected Lance purpose mismatch");
        if(approval.startsWith(PROTECTED_LANCE_READ_PREFIX)){
            org.pangrova.protocol.catalog.ProtectedLanceTaskContract.require(task,approval);return;
        }
        if (approval.startsWith(org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.MARKER)) {
            org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.selected(task, approval);
            return;
        }
        if (approval.startsWith(MATERIALIZATION_READER_PREFIX)
                != org.pangrova.protocol.catalog.MaterializationReaderTaskContract.isCandidate(task)) {
            throw new IllegalArgumentException("Private published generation requires its original reader pin");
        }
        if (approval.startsWith(MATERIALIZATION_READER_PREFIX)) {
            org.pangrova.protocol.catalog.MaterializationReaderTaskContract.require(task, approval);
            return;
        }
        if (approval.startsWith(REMOTE_SHUFFLE_PREFIX)) {
            org.pangrova.protocol.catalog.RemoteShuffleAdmission.require(task, approval);
            return;
        }
        if (approval.startsWith(LANCE_ORDINARY_PREFIX)) {
            org.pangrova.protocol.catalog.LanceOrdinaryAdmission.require(task, approval);
            return;
        }
        if (approval.startsWith(ICEBERG_CDC_PREFIX)) {
            org.pangrova.protocol.catalog.IcebergCdcAdmission.require(task, approval);
            return;
        }
        if (approval.startsWith(REALTIME_EVENT_PREFIX)) {
            if (approval.size() > MAX_WRITE_APPROVAL_BYTES
                    || task.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST
                    || !task.getCdcIngest().hasRealtimeOutput()) {
                throw new IllegalArgumentException("Invalid realtime event approval");
            }
            return;
        }
        if (approval.startsWith(ICEBERG_WRITE_PREFIX) || isPaimonWrite(approval)
                || org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval)) {
            if (approval.size() > MAX_WRITE_APPROVAL_BYTES
                    || task.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE) {
                throw new IllegalArgumentException("Invalid task write approval");
            }
            return;
        }
        if (isPaimonRead(approval)
                != org.pangrova.protocol.catalog.PaimonReadTaskContract.isCandidate(task)) {
            throw new IllegalArgumentException("Changed Paimon read approval purpose");
        }
        if (approval.startsWith(EXTERNAL_LANCE_READ_PREFIX)
                != task.getSplitsList().stream().anyMatch(
                        org.pangrova.protocol.catalog.ExternalLanceReadQualification::isCandidate)) {
            throw new IllegalArgumentException("Changed external Lance approval purpose");
        }
        if (approval.size() > MAX_READ_APPROVAL_BYTES
                || task.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ) {
            throw new IllegalArgumentException("Invalid task read approval");
        }
    }

    /** Attach a detached approval after final binding, leaving the Native request unchanged. */
    public byte[] encode(ByteString approval) {
        if (!taskApproval.isEmpty() && !taskApproval.equals(approval)) {
            throw new IllegalArgumentException("Cannot replace task approval");
        }
        var envelope = TaskSubmission.newBuilder();
        if (!approval.isEmpty()) {
            if (copySourceRead != null) throw new IllegalArgumentException("COPY cannot carry a task approval");
            requireApprovalPurpose(taskRequest, approval);
            if (approval.startsWith(ICEBERG_WRITE_PREFIX)) {
                envelope.setIcebergWriteApproval(approval);
            } else if(approval.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER)){
                envelope.setLanceQualityApproval(approval);
            } else if (approval.startsWith(ORDINARY_LANCE_SCALAR_PREFIX)) {
                envelope.setOrdinaryLanceScalarApproval(approval);
            } else if (approval.startsWith(GENERATION_PREFIX)) {
                envelope.setGenerationApproval(approval);
            } else if (approval.startsWith(DATASET_SNAPSHOT_SCAN_PREFIX)) {
                envelope.setDatasetSnapshotScanApproval(approval);
            } else if (approval.startsWith(DATASET_BLOB_FLIGHT_PREFIX)) {
                envelope.setDatasetBlobFlightApproval(approval);
            } else if (approval.startsWith(PROTECTED_LANCE_READ_PREFIX)) {
                envelope.setProtectedLanceReadApproval(approval);
            } else if (approval.startsWith(MATERIALIZATION_READER_PREFIX)) {
                envelope.setMaterializationReaderApproval(approval);
            } else if (org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval)) {
                envelope.setMaterializationApproval(approval);
            } else if (approval.startsWith(ICEBERG_CDC_PREFIX)) {
                envelope.setIcebergCdcApproval(approval);
            } else if (approval.startsWith(REALTIME_EVENT_PREFIX)) {
                envelope.setRealtimeEventApproval(approval);
            } else if (approval.startsWith(LANCE_ORDINARY_PREFIX)) {
                envelope.setLanceOrdinaryApproval(approval);
            } else if (approval.startsWith(REMOTE_SHUFFLE_PREFIX)) {
                envelope.setRemoteShuffleApproval(approval);
            } else if (isPaimonWrite(approval)) {
                envelope.setPaimonWriteApproval(approval);
            } else if (isPaimonRead(approval)) {
                envelope.setPaimonReadApproval(approval);
            } else if (approval.startsWith(EXTERNAL_LANCE_READ_PREFIX)) {
                envelope.setExternalLanceReadApproval(approval);
            } else if (isIcebergRead(approval)) {
                envelope.setIcebergReadApproval(approval);
            } else if (approval.startsWith(EMBEDDING_PREFIX)) {
                envelope.setEmbeddingApproval(approval);
            } else if (approval.startsWith(QUALITY_READ_PREFIX)) {
                envelope.setQualityReadApproval(approval);
            } else {
                envelope.setTableFreeApproval(approval);
            }
        }
        if (copySourceRead == null) {
            return encodeEnvelope(envelope.setTask(taskRequest).build());
        }
        var scope = copySourceRead.scope();
        var ticket = CopyTaskTicket.newBuilder().setNonce(copySourceRead.nonce())
                .setScope(CopyTaskScope.newBuilder()
                        .setTenantId(scope.tenantId()).setPrincipal(scope.principal())
                        .setProfileName(scope.profileName()).setProfileIncarnationId(scope.profileIncarnationId())
                        .setProfileRevision(scope.profileRevision()).setCanonicalSourceUrl(scope.canonicalSourceUrl())
                        .setManagedStorageRootUri(scope.managedStorageRootUri())
                        .setManagedBackendIdentitySha256(scope.managedBackendIdentitySha256())
                        .setExecutionId(scope.executionId()).setStagingAttemptId(scope.stagingAttemptId())
                        .setOwnerId(scope.ownerId()).setOwnerIncarnation(scope.ownerIncarnation())
                        .setControlEpoch(scope.controlEpoch()).setOwnerFencingToken(scope.ownerFencingToken())
                        .setDeadlineEpochMs(scope.deadlineEpochMs()));
        return encodeEnvelope(envelope.setCopy(CopyTaskSubmission.newBuilder().setCanonicalTask(copyTaskBytes)
                .setTicket(ticket)).build());
    }

    private static byte[] encodeEnvelope(TaskSubmission envelope) {
        if (envelope.getSerializedSize() > MAX_HTTP_BODY_BYTES) {
            throw new IllegalArgumentException("Task submission exceeds the HTTP limit");
        }
        return envelope.toByteArray();
    }

    /** Private Worker RPC payload. Never log or propagate to JNI. */
    public CopySourceReadHttp.RedeemRequest copySourceRead() {
        return copySourceRead;
    }

    /** Returns the immutable parsed canonical task contract. */
    public TaskRequest taskRequest() {
        return taskRequest;
    }

    /** Classifies the admitted task for scheduling and progress reporting. */
    public String taskType() {
        if (taskRequest.hasExecutionOptions()
                && taskRequest.getExecutionOptions().getDirectResultOutput()) {
            return "OUTPUT";
        }
        return switch (taskRequest.getTaskKind()) {
            case TASK_KIND_READ, TASK_KIND_SHUFFLE_READ, TASK_KIND_SHUFFLE_WRITE ->
                "COMPUTE";
            case TASK_KIND_WRITE -> "WRITE";
            case TASK_KIND_BACKGROUND_BUILD -> "BACKGROUND_BUILD";
            case TASK_KIND_BACKGROUND_VALIDATE -> "BACKGROUND_VALIDATE";
            case TASK_KIND_BACKGROUND_EXPORT -> "BACKGROUND_EXPORT";
            case TASK_KIND_CDC_INGEST -> "CDC_INGEST";
            case TASK_KIND_COMPACT_STAGE -> "COMPACT_STAGE";
            default -> throw new IllegalArgumentException(
                    "Unsupported canonical task kind: " + taskRequest.getTaskKind());
        };
    }

    /** Returns the canonical task bytes, preserving the original bytes for private COPY. */
    public byte[] canonicalBytes() {
        return copyTaskBytes == null ? taskRequest.toByteArray() : copyTaskBytes.toByteArray();
    }

    @Override
    public boolean equals(Object other) {
        return this == other
                || other instanceof SubmitTaskRequest that
                && taskRequest.equals(that.taskRequest)
                && taskApproval.equals(that.taskApproval)
                && Objects.equals(copySourceRead, that.copySourceRead)
                && Objects.equals(copyTaskBytes, that.copyTaskBytes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(taskRequest, copySourceRead, copyTaskBytes, taskApproval);
    }

    @Override
    public String toString() {
        int size = copyTaskBytes == null ? taskRequest.getSerializedSize() : copyTaskBytes.size();
        return "SubmitTaskRequest[canonicalBytes=" + size
                + ", copySourceRead=" + (copySourceRead == null ? "absent" : "REDACTED") + "]";
    }

    private void requireCopySourceBinding() {
        boolean canonicalCopy = taskRequest.hasCopySourceStagingCommandSha256();
        if (canonicalCopy != (copySourceRead != null)) {
            throw new IllegalArgumentException("COPY staging command and private ticket must be paired");
        }
        if (!canonicalCopy) {
            return;
        }
        requireDigestBinding();
        requireAttemptBinding();
    }

    private void requireDigestBinding() {
        var checksum = taskRequest.getCopySourceStagingCommandSha256();
        if (checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != SHA256_BYTES
                || !checksum.getDigest().equals(ByteString.copyFrom(
                        HexFormat.of().parseHex(copySourceRead.scope().commandSha256())))) {
            throw new IllegalArgumentException("COPY staging command digest does not match private scope");
        }
    }

    private void requireAttemptBinding() {
        var scope = copySourceRead.scope();
        var attempt = taskRequest.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (!scope.tenantId().equals(taskRequest.getSecurity().getTenantId())
                || !scope.principal().equals(taskRequest.getSecurity().getPrincipal())
                || !scope.executionId().equals(attempt.getQueryOrJobId())
                || !scope.stagingAttemptId().equals(attempt.getTaskId())
                || scope.controlEpoch() != attempt.getControlEpoch()
                || !attempt.hasExecutionOwner()
                || !scope.ownerId().equals(owner.getOwnerId())
                || !scope.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || scope.ownerFencingToken() != owner.getFencingToken()
                || scope.deadlineEpochMs() != taskRequest.getDeadlineEpochMs()) {
            throw new IllegalArgumentException("COPY private ticket is not bound to the canonical task attempt");
        }
    }
}
