package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.MetaBackupAdmitPutRequest;
import org.pangrova.protocol.meta.v1.MetaBackupAdmitPutResponse;
import org.pangrova.protocol.meta.v1.MetaBackupAuthorityObservation;
import org.pangrova.protocol.meta.v1.MetaBackupAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityFrame;
import org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityHeader;
import org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityObservation;
import org.pangrova.protocol.meta.v1.MetaBackupWitnessChunk;
import org.pangrova.protocol.meta.v1.MetaReceiptAdmissionWitness;
import org.pangrova.protocol.meta.v1.MetaBackupOperationAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.MetaBackupOwner;
import org.pangrova.protocol.meta.v1.MetaBackupSlotClaim;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAdmitRequest;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAdmitResponse;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityObservation;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionStart;
import org.pangrova.protocol.meta.v1.MetaReceiptAdmissionKind;
import org.pangrova.protocol.meta.v1.MetaReceiptAdmissionPurpose;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RaftLogId;

import java.time.Instant;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** One dedicated reverse authority port, borrowing only the selected MetaClient channel. */
@Internal
public final class MetaBackupAuthorityClient {
    private static final int MAX_FRAME = 32 * 1024;
    private static final ByteString ZERO_DIGEST = ByteString.copyFrom(new byte[32]);
    public static final long MAX_CAPTURED_WITNESS_BYTES = 269_485_865L;
    private static final int WITNESS_CHUNK_BYTES = 64 * 1024;
    private static final MethodDescriptor<MetaBackupAuthorityRequest, MetaBackupAuthorityObservation> READ =
            MetaWireCodec.boundedResponse(MetaBackupOperationAuthorityServiceGrpc.getReadCurrentBackupAuthorityMethod(),
                    MetaBackupAuthorityObservation.parser(), MAX_FRAME);
    private static final MethodDescriptor<MetaBackupCapturedAuthorityFrame, MetaBackupCapturedAuthorityObservation>
            READ_CAPTURED =
            MetaWireCodec.boundedResponse(
                    MetaBackupOperationAuthorityServiceGrpc.getReadCurrentCapturedBackupAuthorityMethod(),
                    MetaBackupCapturedAuthorityObservation.parser(), MAX_FRAME);
    private static final MethodDescriptor<MetaBackupAdmitPutRequest, MetaBackupAdmitPutResponse> ADMIT =
            MetaWireCodec.boundedResponse(MetaBackupOperationAuthorityServiceGrpc.getAdmitBackupPutMethod(),
                    MetaBackupAdmitPutResponse.parser(), MAX_FRAME);
    /** Reverse authority endpoints must emit the selected observer before the provider identity. */
    public static final MethodDescriptor<MetaCoverageExtensionAuthorityRequest,
            MetaCoverageExtensionAuthorityObservation> COVERAGE_READ = MetaWireCodec.boundedResponse(
                    MetaBackupOperationAuthorityServiceGrpc.getReadCurrentCoverageExtensionMethod(),
                    MetaCoverageExtensionAuthorityObservation.parser(), MAX_FRAME);
    private static final MethodDescriptor<MetaCoverageExtensionAdmitRequest, MetaCoverageExtensionAdmitResponse>
            COVERAGE_ADMIT = MetaWireCodec.boundedResponse(
                    MetaBackupOperationAuthorityServiceGrpc.getAdmitCoverageExtensionMethod(),
                    MetaCoverageExtensionAdmitResponse.parser(), MAX_FRAME);
    private final Channel channel;
    private final ReadRoute route;
    private final String logicalId;
    private final String processIncarnation;

    MetaBackupAuthorityClient(Channel channel, MetaRoute route, String logicalId, String processIncarnation) {
        this.channel = Objects.requireNonNull(channel);
        this.logicalId = Objects.requireNonNull(logicalId);
        this.processIncarnation = Objects.requireNonNull(processIncarnation);
        if (logicalId.isBlank()
                || !java.util.UUID.fromString(processIncarnation).toString().equals(processIncarnation)) {
            throw new IllegalArgumentException("Invalid actual provider process identity");
        }
        this.route = MetaWireCodec.encodeRoute(route);
        if (!ByteString.copyFromUtf8("system/root-directory/v1").equals(this.route.getScopeId())) {
            throw new IllegalArgumentException("Backup provider requires the canonical root scope");
        }
    }

    /** Fresh original scoped read authorization. This reply cannot admit a PUT. */
    public MetaBackupAuthorityObservation read(MetaBackupAuthorityRequest request, MetaCallDeadline deadline) {
        return readSelected(request, deadline);
    }

    public static final int MAX_ORIGINAL_INTENT_BYTES = 4_227_072;
    private static final int MAX_WORKER_RESOLVE_INTENT_BYTES = 194;
    private static final int MAX_EXECUTION_INTENT_BYTES = 4_096;
    private static final int MAX_JOURNAL_INTENT_BYTES = 131_072;
    private static final int MAX_TASK_WINDOW_INTENT_BYTES = 8_192;
    private static final int MAX_SOURCE_AUTHORITY_INTENT_BYTES = 524_561;
    private static final int MAX_SOURCE_BOOTSTRAP_INTENT_BYTES = 1_312_773;
    private static final int MAX_SOURCE_HISTORY_READ_BYTES = 16_384;

    /** Original typed canonical decoder limits; no independent wire grant. */
    public static int originalIntentLimit(MetaReceiptAdmissionWitness witness) {
        requireDigest(witness.getStableIntentSha256());
        requireDigest(witness.getOriginalUserCertificateSha256());
        requireDigest(witness.getOriginalUserAuthoritySha256());
        requireDigest(witness.getRootCommitmentSha256());
        requireLog(witness.getExpectedApplied());
        if (!witness.hasScopeRoute() || witness.getArchiveOperationId().isEmpty()
                || witness.getArchiveOperationId().size() > 128) {
            throw new IllegalArgumentException("Missing exact original cold receipt admission identity");
        }
        var purpose = witness.getPurpose();
        var kind = witness.getReceiptKind();
        IntentLimit selected = switch (purpose) {
            case META_RECEIPT_ADMISSION_PURPOSE_WORKER_MUTATION,
                    META_RECEIPT_ADMISSION_PURPOSE_WORKER_RESOLVE -> {
                requireReceiptKind(kind, MetaReceiptAdmissionKind.META_RECEIPT_ADMISSION_KIND_WORKER,
                        "Worker");
                yield new IntentLimit("system/worker-registry/v1",
                        purpose == MetaReceiptAdmissionPurpose.META_RECEIPT_ADMISSION_PURPOSE_WORKER_RESOLVE
                                ? MAX_WORKER_RESOLVE_INTENT_BYTES : MAX_ORIGINAL_INTENT_BYTES,
                        purpose != MetaReceiptAdmissionPurpose.META_RECEIPT_ADMISSION_PURPOSE_WORKER_RESOLVE);
            }
            case META_RECEIPT_ADMISSION_PURPOSE_EXECUTION_MUTATION,
                    META_RECEIPT_ADMISSION_PURPOSE_EXECUTION_RESOLVE -> {
                requireReceiptKind(kind, MetaReceiptAdmissionKind.META_RECEIPT_ADMISSION_KIND_EXECUTION_OWNER,
                        "ExecutionOwner");
                yield new IntentLimit("system/execution-owner/v1", MAX_EXECUTION_INTENT_BYTES, true);
            }
            case META_RECEIPT_ADMISSION_PURPOSE_QUERY_JOURNAL_MUTATION,
                    META_RECEIPT_ADMISSION_PURPOSE_QUERY_JOURNAL_RESOLVE -> {
                requireReceiptKind(kind, MetaReceiptAdmissionKind.META_RECEIPT_ADMISSION_KIND_QUERY_JOURNAL,
                        "QueryJournal");
                yield new IntentLimit("system/execution-owner/v1", MAX_JOURNAL_INTENT_BYTES, true);
            }
            case META_RECEIPT_ADMISSION_PURPOSE_TASK_WINDOW_MUTATION,
                    META_RECEIPT_ADMISSION_PURPOSE_TASK_WINDOW_RESOLVE -> {
                requireReceiptKind(kind, MetaReceiptAdmissionKind.META_RECEIPT_ADMISSION_KIND_TASK_WINDOW,
                        "TaskWindow");
                yield new IntentLimit("system/execution-owner/v1", MAX_TASK_WINDOW_INTENT_BYTES, true);
            }
            case META_RECEIPT_ADMISSION_PURPOSE_SOURCE_AUTHORITY_MUTATION,
                    META_RECEIPT_ADMISSION_PURPOSE_SOURCE_AUTHORITY_RESOLVE -> {
                requireReceiptKind(kind, MetaReceiptAdmissionKind.META_RECEIPT_ADMISSION_KIND_SOURCE_AUTHORITY,
                        "SourceAuthority");
                yield new IntentLimit("system/security-source-publication/v1",
                        MAX_SOURCE_AUTHORITY_INTENT_BYTES, true);
            }
            case META_RECEIPT_ADMISSION_PURPOSE_SOURCE_BOOTSTRAP_MUTATION,
                    META_RECEIPT_ADMISSION_PURPOSE_SOURCE_BOOTSTRAP_RESOLVE -> {
                requireReceiptKind(kind, MetaReceiptAdmissionKind.META_RECEIPT_ADMISSION_KIND_SOURCE_AUTHORITY,
                        "SourceAuthority");
                yield new IntentLimit("system/security-source-publication/v1",
                        MAX_SOURCE_BOOTSTRAP_INTENT_BYTES, true);
            }
            case META_RECEIPT_ADMISSION_PURPOSE_SOURCE_AUTHORITY_HISTORY_READ -> {
                requireReceiptKind(kind, MetaReceiptAdmissionKind.META_RECEIPT_ADMISSION_KIND_SOURCE_AUTHORITY,
                        "SourceAuthority");
                yield new IntentLimit("system/security-source-publication/v1", MAX_SOURCE_HISTORY_READ_BYTES,
                        false);
            }
            case META_RECEIPT_ADMISSION_PURPOSE_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("Unknown exact cold receipt admission purpose");
        };
        if (!ByteString.copyFromUtf8(selected.scope()).equals(witness.getScopeRoute().getScopeId())
                || selected.deadlineRequired() != witness.hasOriginalAbsoluteDeadline()) {
            throw new IllegalArgumentException("Cold receipt admission scope/deadline differs from typed purpose");
        }
        if (witness.hasOriginalAbsoluteDeadline()) instant(witness.getOriginalAbsoluteDeadline());
        return selected.limit();
    }

    private record IntentLimit(String scope, int limit, boolean deadlineRequired) {}

    private static void requireReceiptKind(MetaReceiptAdmissionKind actual, MetaReceiptAdmissionKind expected,
            String domain) {
        if (actual != expected) {
            throw new IllegalArgumentException("Wrong exact " + domain + " receipt kind");
        }
    }

    /** Send the same exact bounded spool each time; never materialize the witness in one message. */
    public MetaBackupAuthorityObservation readCaptured(MetaBackupAuthorityRequest request, long witnessBytes,
            ByteString witnessSha256, InputStream original, long intentBytes, ByteString intentSha256,
            InputStream originalIntent, MetaCallDeadline deadline) throws IOException {
        requireDigest(request.getOriginalPeerCertificateSha256());
        requireDigest(witnessSha256);
        MetaWireCodec.requireKnown(request);
        if (!request.hasRead()
                || !(request.getRead().hasCapturedWitness() || request.getRead().hasCapturedCustody()
                        || request.getRead().hasCoverageCurrentWitness()
                        || request.getRead().hasReceiptIndexPathWitness()
                        || request.getRead().hasReceiptAdmissionWitness())
                || witnessBytes < 0 || witnessBytes > MAX_CAPTURED_WITNESS_BYTES
                || (request.getRead().hasCapturedWitness()
                        || request.getRead().hasCoverageCurrentWitness()
                        || request.getRead().hasReceiptIndexPathWitness()
                        || request.getRead().hasReceiptAdmissionWitness())
                        != (witnessBytes > 0)) {
            throw new IllegalArgumentException("Invalid exact captured witness framing");
        }
        requireRoute(request.getRead().getRoute());
        if (request.getRead().hasCoverageCurrentWitness()) {
            var current = request.getRead().getCoverageCurrentWitness();
            requireCoverageScope(current.getScopeRoute());
            requireDigest(current.getExpectedProgressSha256());
            if (!current.hasCurrentOwner() || !request.getRead().getCanonicalSnapshotManifestSha256().isEmpty()
                    || !current.getCurrentOwner().getCertificateSha256()
                            .equals(request.getOriginalPeerCertificateSha256())) {
                throw new IllegalArgumentException("Current coverage witness differs from exact original owner");
            }
        }
        if (request.getRead().hasReceiptIndexPathWitness()) {
            var current = request.getRead().getReceiptIndexPathWitness();
            requireCoverageScope(current.getScopeRoute());
            requireDigest(current.getRootCommitmentSha256());
            requireLog(current.getExpectedApplied());
            if (!current.hasCurrentOwner() || !current.hasTransferSequence() || current.getTransferSequence() == 0
                    || current.getArchiveOperationId().isEmpty() || current.getArchiveOperationId().size() > 128
                    || !request.getRead().getCanonicalSnapshotManifestSha256().isEmpty()
                    || !current.getCurrentOwner().getCertificateSha256()
                            .equals(request.getOriginalPeerCertificateSha256())) {
                throw new IllegalArgumentException("Receipt index path differs from exact original owner");
            }
        }
        boolean admission = request.getRead().hasReceiptAdmissionWitness();
        if (admission) {
            var current = request.getRead().getReceiptAdmissionWitness();
            requireCoverageScope(current.getScopeRoute());
            requireDigest(intentSha256);
            if (intentBytes <= 0 || intentBytes > originalIntentLimit(current)
                    || !request.getRead().getCanonicalSnapshotManifestSha256().isEmpty()) {
                throw new IllegalArgumentException("Cold original intent framing exceeds typed bound");
            }
        } else if (intentBytes != 0 || !intentSha256.isEmpty()) {
            throw new IllegalArgumentException("Original intent section is permitted only for cold admission");
        }
        Instant absolute = instant(request.getRead().getAbsoluteDeadline());
        deadline.limit(absolute);
        var headerBuilder = MetaBackupCapturedAuthorityHeader.newBuilder().setRequest(request)
                .setWitnessBytes(witnessBytes).setWitnessSha256(witnessSha256);
        if (admission) headerBuilder.setOriginalIntentBytes(intentBytes).setOriginalIntentSha256(intentSha256);
        var header = headerBuilder.build();
        if (header.getSerializedSize() > MAX_FRAME) {
            throw new IllegalArgumentException("Captured authority header exceeds bound");
        }
        var call = ClientCalls.blockingClientStreamingCall(channel, READ_CAPTURED, CallOptions.DEFAULT
                .withDeadlineAfter(deadline.remainingNanos(), TimeUnit.NANOSECONDS));
        try {
            if (!call.write(MetaBackupCapturedAuthorityFrame.newBuilder().setHeader(header).build(),
                    deadline.remainingNanos(), TimeUnit.NANOSECONDS)) {
                call.read(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
                throw invalid("Captured authority rejected header before complete witness");
            }
            if (admission) {
                writeSection(call, originalIntent, intentBytes, intentSha256, true, deadline);
            } else if (originalIntent.read() != -1) {
                throw new IOException("Unexpected original intent bytes");
            }
            writeSection(call, original, witnessBytes, witnessSha256, false, deadline);
            call.halfClose();
            var response = call.read(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            if (response == null || !response.hasObservation() || !response.hasWitnessBytes()
                    || response.getWitnessBytes() != witnessBytes
                    || !MessageDigest.isEqual(response.getWitnessSha256().toByteArray(), witnessSha256.toByteArray())
                    || admission != response.hasOriginalIntentBytes()
                    || admission && (response.getOriginalIntentBytes() != intentBytes
                            || !MessageDigest.isEqual(response.getOriginalIntentSha256().toByteArray(),
                                    intentSha256.toByteArray()))
                    || !admission && !response.getOriginalIntentSha256().isEmpty()
                    || call.read(deadline.remainingNanos(), TimeUnit.NANOSECONDS) != null) {
                throw invalid("Captured authority did not echo one complete original witness");
            }
            return requireObservation(request, response.getObservation(), absolute, deadline);
        } catch (io.grpc.StatusException failure) {
            throw failure.getStatus().asRuntimeException();
        } catch (java.util.concurrent.TimeoutException failure) {
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.asRuntimeException();
        } finally {
            call.cancel("Captured authority stream finished", null);
        }
    }

    private static void writeSection(
            io.grpc.stub.BlockingClientCall<MetaBackupCapturedAuthorityFrame,
                    MetaBackupCapturedAuthorityObservation> call,
            InputStream input, long bytes, ByteString digest, boolean originalIntent, MetaCallDeadline deadline)
            throws IOException, io.grpc.StatusException, InterruptedException, java.util.concurrent.TimeoutException {
        var sha = org.pangrova.common.crypto.Sha256Digests.sha256();
        long offset = 0;
        byte[] buffer = new byte[WITNESS_CHUNK_BYTES];
        while (offset < bytes) {
            deadline.requireLive();
            int count = input.read(buffer, 0, (int) Math.min(buffer.length, bytes - offset));
            if (count <= 0) throw new IOException("Captured proof spool ended early");
            sha.update(buffer, 0, count);
            var chunk = MetaBackupWitnessChunk.newBuilder().setOffset(offset)
                    .setData(ByteString.copyFrom(buffer, 0, count)).build();
            var frame = MetaBackupCapturedAuthorityFrame.newBuilder();
            if (originalIntent) frame.setOriginalIntentChunk(chunk);
            else frame.setChunk(chunk);
            if (!call.write(frame.build(), deadline.remainingNanos(), TimeUnit.NANOSECONDS)) {
                call.read(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
                throw invalid("Captured authority closed before complete original proof");
            }
            offset += count;
        }
        if (input.read() != -1 || !MessageDigest.isEqual(sha.digest(), digest.toByteArray())) {
            throw new IOException("Captured proof spool differs from exact original framing");
        }
    }

    private MetaBackupAuthorityObservation readSelected(MetaBackupAuthorityRequest request, MetaCallDeadline deadline) {
        if (request.hasRead() && (request.getRead().hasCapturedWitness() || request.getRead().hasCapturedCustody()
                || request.getRead().hasCoverageCurrentWitness()
                        || request.getRead().hasReceiptIndexPathWitness()
                        || request.getRead().hasReceiptAdmissionWitness())) {
            throw new IllegalArgumentException("Wrong exact backup authority method");
        }
        requireDigest(request.getOriginalPeerCertificateSha256());
        MetaWireCodec.requireKnown(request);
        var absolute = switch (request.getOperationCase()) {
            case PREFLIGHT -> {
                requireBackupClaim(request.getPreflight().getClaim());
                yield instant(request.getPreflight().getClaim().getAbsoluteDeadline());
            }
            case VERIFY -> {
                requireBackupClaim(request.getVerify().getStarted().getClaim());
                var verification = request.getVerify();
                var frozen = verification.getStarted().getClaim();
                boolean ordinary = switch (frozen.getSlot()) {
                    case META_BACKUP_SLOT_RECEIPT, META_BACKUP_SLOT_INDEX -> true;
                    case META_BACKUP_SLOT_UNSPECIFIED, META_BACKUP_SLOT_MANIFEST, META_BACKUP_SLOT_CONTENT,
                            UNRECOGNIZED -> false;
                };
                if (!verification.hasRequiredThrough()
                        || (ordinary
                        ? instant(verification.getRequiredThrough()).isBefore(instant(frozen.getRequiredThrough()))
                        : !verification.getRequiredThrough().equals(frozen.getRequiredThrough()))) {
                    throw new IllegalArgumentException("Verification violates frozen original required retention");
                }
                if (!request.getVerify().hasAbsoluteDeadline()) {
                    throw new IllegalArgumentException("Missing current immutable-ACK verification deadline");
                }
                // Original START is immutable evidence. The exact current recovery
                // owner must have its own independently authorized bounded attempt.
                yield instant(request.getVerify().getAbsoluteDeadline());
            }
            case READ -> {
                requireRoute(request.getRead().getRoute());
                yield instant(request.getRead().getAbsoluteDeadline());
            }
            case PREVIEW_PUT -> {
                requireBackupClaim(request.getPreviewPut().getClaim());
                if (!request.getPreviewPut().hasStartedAt()) {
                    throw new IllegalArgumentException("Missing original START");
                }
                requireLog(request.getPreviewPut().getStartedAt());
                yield instant(request.getPreviewPut().getClaim().getAbsoluteDeadline());
            }
            case OPERATION_NOT_SET -> throw new IllegalArgumentException("Missing exact backup operation");
        };
        deadline.limit(absolute);
        return requireObservation(request,
                MetaClient.unary(channel, READ, request, MAX_FRAME, deadline), absolute, deadline);
    }

    private void requireBackupClaim(MetaBackupSlotClaim claim) {
        switch (claim.getSlot()) {
            case META_BACKUP_SLOT_MANIFEST, META_BACKUP_SLOT_CONTENT -> {
                if (!claim.getArchiveOperationId().isEmpty()) {
                    throw new IllegalArgumentException("Backup has no receipt/index op");
                }
                requireRoute(claim.getRoute());
            }
            case META_BACKUP_SLOT_RECEIPT, META_BACKUP_SLOT_INDEX -> {
                if (claim.getArchiveOperationId().isEmpty() || claim.getArchiveOperationId().size() > 128) {
                    throw new IllegalArgumentException("Missing exact original receipt/index operation");
                }
                requireCoverageScope(claim.getRoute());
            }
            case META_BACKUP_SLOT_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("Unknown exact archive slot");
            default -> throw new IllegalArgumentException("Unknown exact archive slot");
        }
        if (!claim.hasAbsoluteDeadline() || !claim.hasRequiredThrough()
                || !instant(claim.getRequiredThrough()).isAfter(instant(claim.getAbsoluteDeadline()))) {
            throw new IllegalArgumentException("Missing exact frozen original retention horizon");
        }
    }

    private MetaBackupAuthorityObservation requireObservation(MetaBackupAuthorityRequest request,
            MetaBackupAuthorityObservation result, Instant absolute, MetaCallDeadline deadline) {
        if (!result.hasRequest() || !result.getRequest().equals(request)
                || !result.hasObservedApplied() || !result.hasExpiresAt()) {
            throw invalid("Backup authority original observation mismatch");
        }
        requireProcess(result.getProviderLogicalId(), result.getProviderProcessIncarnation());
        requireLog(result.getObservedApplied());
        RaftLogId minimum = switch (request.getOperationCase()) {
            case PREFLIGHT -> request.getPreflight().getExpectedApplied();
            case VERIFY -> request.getVerify().getAcknowledgedAt();
            case PREVIEW_PUT -> request.getPreviewPut().getStartedAt();
            case READ -> request.getRead().hasReceiptIndexPathWitness()
                    ? request.getRead().getReceiptIndexPathWitness().getExpectedApplied()
                    : request.getRead().hasReceiptAdmissionWitness()
                            ? request.getRead().getReceiptAdmissionWitness().getExpectedApplied() : null;
            default -> null;
        };
        if (minimum != null) {
            requireLog(minimum);
            if (!minimum.equals(result.getObservedApplied())
                    && !MetaWireCodec.later(minimum, result.getObservedApplied())) {
                throw invalid("Backup authority observation regressed behind original operation");
            }
        }
        if (result.hasPreview() != request.hasPreviewPut()) throw invalid("Wrong backup authority observation kind");
        if (result.hasPreview()) {
            var preview = result.getPreview();
            requireDigest(preview.getClaimId());
            requireDigest(preview.getProviderCertificateSha256());
            requireDigest(preview.getProviderEnrollmentSha256());
            requireDigest(preview.getPermanentProcessSha256());
            if (!preview.hasProviderEnrollmentRevision() || preview.getProviderEnrollmentRevision() == 0) {
                throw invalid("Missing exact provider enrollment");
            }
        }
        var expires = instant(result.getExpiresAt());
        if (expires.isAfter(absolute)) throw invalid("Backup authority extended the original deadline");
        deadline.limit(expires);
        return result;
    }

    /** Exclusive original durable admission. There is deliberately no retry or resolve-success API. */
    public MetaBackupAdmitPutResponse admit(MetaBackupAdmitPutRequest request,
            MetaBackupAuthorityObservation observation, ByteString providerLeaf, MetaCallDeadline deadline) {
        if (!observation.hasPreview() || !observation.getRequest().hasPreviewPut()
                || !observation.getRequest().getPreviewPut().equals(request.getStarted())) {
            throw new IllegalArgumentException("Admission lacks the matching current root preview");
        }
        requireProcess(observation.getProviderLogicalId(), observation.getProviderProcessIncarnation());
        var preview = observation.getPreview();
        requireBackupClaim(request.getStarted().getClaim());
        requireDigest(request.getOriginalPeerCertificateSha256());
        requireDigest(request.getClaimId());
        requireDigest(providerLeaf);
        if (!request.getClaimId().equals(preview.getClaimId())
                || !preview.getProviderCertificateSha256().equals(providerLeaf)
                || request.getProviderEnrollmentRevision() != preview.getProviderEnrollmentRevision()) {
            throw new IllegalArgumentException("Admission differs from current root preview");
        }
        if (!request.hasProviderEnrollmentRevision() || request.getProviderEnrollmentRevision() == 0
                || !request.getStarted().hasStartedAt()) throw new IllegalArgumentException("Missing exact admission");
        requireLog(request.getStarted().getStartedAt());
        MetaWireCodec.requireKnown(request);
        Instant absolute = instant(request.getStarted().getClaim().getAbsoluteDeadline());
        deadline.limit(absolute);
        var result = MetaClient.unary(channel, ADMIT, request, MAX_FRAME, deadline);
        requireProcess(result.getProviderLogicalId(), result.getProviderProcessIncarnation());
        var admission = result.getAdmission();
        if (!result.hasStarted() || !result.getStarted().equals(request.getStarted())
                || !result.hasAdmission() || !admission.hasStartedAt() || !admission.hasAdmittedAt()
                || !admission.getStartedAt().equals(request.getStarted().getStartedAt())
                || !admission.getClaimId().equals(request.getClaimId())
                || !admission.getProviderCertificateSha256().equals(providerLeaf)
                || !admission.hasProviderEnrollmentRevision()
                || admission.getProviderEnrollmentRevision() != request.getProviderEnrollmentRevision()
                || !admission.getProviderEnrollmentSha256().equals(preview.getProviderEnrollmentSha256())
                || !admission.getPermanentProcessSha256().equals(preview.getPermanentProcessSha256())
                || !result.hasExpiresAt()) {
            throw invalid("Original backup admission identity mismatch");
        }
        requireLog(admission.getAdmittedAt());
        if (!MetaWireCodec.later(admission.getStartedAt(), admission.getAdmittedAt())
                || !MetaWireCodec.later(observation.getObservedApplied(), admission.getAdmittedAt())) {
            throw invalid("Original backup admission did not advance full log identity");
        }
        Instant expires = instant(result.getExpiresAt());
        if (expires.isAfter(absolute)) throw invalid("Backup admission extended the original deadline");
        deadline.limit(expires);
        return result;
    }

    /** Only the current root's exact same-scope observation; cannot admit physical mutation. */
    public MetaCoverageExtensionAuthorityObservation readCoverage(MetaCoverageExtensionAuthorityRequest request,
            ByteString providerLeaf, MetaCallDeadline deadline) {
        MetaWireCodec.requireKnown(request);
        requireDigest(request.getOriginalPeerCertificateSha256());
        requireDigest(providerLeaf);
        MetaCoverageExtensionStart start = switch (request.getPurposeCase()) {
            case PREVIEW_STARTED -> request.getPreviewStarted();
            case RECONCILE_ADMITTED -> request.getReconcileAdmitted().getOriginalStart();
            default -> throw new IllegalArgumentException("Missing original coverage extension purpose");
        };
        requireCoverageStart(start);
        var minimum = start.getStartedAt();
        Instant absolute;
        if (request.hasPreviewStarted()) {
            requireCoverageCaller(start.getOriginalOwner(), request.getOriginalPeerCertificateSha256());
            absolute = instant(start.getAbsoluteDeadline());
        } else {
            var reconcile = request.getReconcileAdmitted();
            requireDigest(reconcile.getExpectedCurrentProgressSha256());
            if (!reconcile.hasOriginalAdmission() || !reconcile.hasCurrentOwner() || !reconcile.hasAbsoluteDeadline()) {
                throw new IllegalArgumentException("Incomplete current coverage reconciliation");
            }
            // The current observer can succeed the original provider. Its owner, not
            // the historical START owner, is the peer on this read-only request.
            requireCoverageOwner(reconcile.getCurrentOwner());
            requireCoverageCaller(reconcile.getCurrentOwner(), request.getOriginalPeerCertificateSha256());
            var admitted = reconcile.getOriginalAdmission();
            if (!admitted.hasProviderAdmission() || !admitted.hasOriginalAbsoluteDeadline()
                    || !admitted.getPriorProgressSha256().equals(start.getExpectedProgressSha256())
                    || !admitted.getOriginalAbsoluteDeadline().equals(start.getAbsoluteDeadline())
                    || !admitted.getProviderAdmission().getStartedAt().equals(start.getStartedAt())) {
                throw new IllegalArgumentException("Original coverage admission differs from immutable START");
            }
            var original = admitted.getProviderAdmission();
            minimum = original.getAdmittedAt();
            MetaWireCodec.requireLog(minimum);
            requireDigest(original.getClaimId());
            requireDigest(original.getProviderCertificateSha256());
            requireDigest(original.getProviderEnrollmentSha256());
            requireDigest(original.getPermanentProcessSha256());
            if (!MetaWireCodec.later(start.getStartedAt(), minimum)
                    || !enrolledAt(original.getProviderEnrollmentRevision(), minimum)) {
                throw new IllegalArgumentException("Invalid original coverage admission");
            }
            absolute = coverageInstant(reconcile.getAbsoluteDeadline());
        }
        deadline.limit(absolute);
        var response = MetaClient.unary(channel, COVERAGE_READ, request, MAX_FRAME, deadline);
        requireProcess(response.getProviderLogicalId(), response.getProviderProcessIncarnation());
        if (!response.hasRequest() || !response.getRequest().equals(request) || !response.hasObservedApplied()
                || !response.hasExpiresAt()) throw invalid("Coverage authority exact observation differs");
        requireLog(response.getObservedApplied());
        if (!minimum.equals(response.getObservedApplied())
                && !MetaWireCodec.later(minimum, response.getObservedApplied())) {
            throw invalid("Coverage authority regressed behind original operation");
        }
        if (request.hasPreviewStarted()) {
            if (!response.hasPreviewStarted()) throw invalid("Missing exact coverage preview");
            var preview = response.getPreviewStarted();
            if (!preview.getProviderCertificateSha256().equals(providerLeaf)
                    || !enrolledAt(preview.getProviderEnrollmentRevision(), response.getObservedApplied())) {
                throw invalid("Coverage preview current provider enrollment differs");
            }
            requireDigest(preview.getClaimId());
            requireDigest(preview.getProviderEnrollmentSha256());
            requireDigest(preview.getPermanentProcessSha256());
        } else {
            if (!response.hasCurrentReadOnlyObserver()) throw invalid("Missing exact coverage read-only observer");
            var observer = response.getCurrentReadOnlyObserver();
            if (!observer.getCertificateSha256().equals(providerLeaf)
                    || !enrolledAt(observer.getEnrollmentRevision(), response.getObservedApplied())) {
                throw invalid("Coverage read-only observer current provider enrollment differs");
            }
            requireDigest(observer.getEnrollmentSha256());
            requireDigest(observer.getPermanentProcessSha256());
        }
        var expires = instant(response.getExpiresAt());
        if (expires.isAfter(absolute)) throw invalid("Coverage observation extended original deadline");
        deadline.limit(expires);
        return response;
    }

    /** A known fresh durable CAS, only once: UNKNOWN never invokes SDK mutation. */
    public MetaCoverageExtensionAdmitResponse admitCoverage(MetaCoverageExtensionAdmitRequest request,
            MetaCoverageExtensionAuthorityObservation previewObservation, ByteString providerLeaf,
            MetaCallDeadline deadline) {
        MetaWireCodec.requireKnown(request);
        var start = request.getOriginalStart();
        requireCoverageStart(start);
        requireCoverageCaller(start.getOriginalOwner(), request.getOriginalPeerCertificateSha256());
        if (!previewObservation.hasPreviewStarted() || !previewObservation.hasRequest()
                || !previewObservation.getRequest().hasPreviewStarted()
                || !previewObservation.getRequest().getPreviewStarted().equals(start)
                || !previewObservation.getRequest().getOriginalPeerCertificateSha256()
                        .equals(request.getOriginalPeerCertificateSha256())) {
            throw new IllegalArgumentException("Coverage admission lacks exact prior preview");
        }
        var preview = previewObservation.getPreviewStarted();
        requireProcess(previewObservation.getProviderLogicalId(), previewObservation.getProviderProcessIncarnation());
        if (!request.getClaimId().equals(preview.getClaimId())
                || !request.hasProviderEnrollmentRevision()
                || request.getProviderEnrollmentRevision() != preview.getProviderEnrollmentRevision()
                || !preview.getProviderCertificateSha256().equals(providerLeaf)) {
            throw new IllegalArgumentException("Coverage admission does not match current provider");
        }
        var absolute = instant(start.getAbsoluteDeadline());
        deadline.limit(absolute);
        var response = MetaClient.unary(channel, COVERAGE_ADMIT, request, MAX_FRAME, deadline);
        requireProcess(response.getProviderLogicalId(), response.getProviderProcessIncarnation());
        if (!response.hasOriginalStart() || !response.getOriginalStart().equals(start)
                || !response.hasAdmission() || !response.hasExpiresAt()) {
            throw invalid("Coverage admission differs from immutable START");
        }
        var admission = response.getAdmission();
        var physical = admission.getProviderAdmission();
        if (!admission.hasProviderAdmission() || !admission.hasOriginalAbsoluteDeadline()
                || !admission.getOriginalAbsoluteDeadline().equals(start.getAbsoluteDeadline())
                || !admission.getPriorProgressSha256().equals(start.getExpectedProgressSha256())
                || !physical.hasStartedAt() || !physical.getStartedAt().equals(start.getStartedAt())
                || !physical.hasAdmittedAt() || !physical.getClaimId().equals(request.getClaimId())
                || !physical.getProviderCertificateSha256().equals(providerLeaf)
                || !physical.hasProviderEnrollmentRevision()
                || physical.getProviderEnrollmentRevision() != request.getProviderEnrollmentRevision()
                || !physical.getProviderEnrollmentSha256().equals(preview.getProviderEnrollmentSha256())
                || !physical.getPermanentProcessSha256().equals(preview.getPermanentProcessSha256())) {
            throw invalid("Coverage admission original identity differs");
        }
        requireLog(physical.getAdmittedAt());
        if (!MetaWireCodec.later(start.getStartedAt(), physical.getAdmittedAt())
                || !MetaWireCodec.later(previewObservation.getObservedApplied(), physical.getAdmittedAt())) {
            throw invalid("Coverage admission did not advance full selected log identity");
        }
        requireDigest(response.getAdmittedProgressSha256());
        var expires = instant(response.getExpiresAt());
        if (expires.isAfter(absolute)) throw invalid("Coverage admission extended original deadline");
        deadline.limit(expires);
        return response;
    }

    private static boolean enrolledAt(long revision, RaftLogId cut) {
        return revision != 0 && Long.compareUnsigned(revision, cut.getIndex()) <= 0;
    }

    private static void requireCoverageOwner(MetaBackupOwner owner) {
        if (!AnchorIdentity.ROOT_RECOVERY_EXECUTION.equals(owner.getExecutionId()) || owner.getFencingToken() <= 0) {
            throw new IllegalArgumentException("Missing exact root recovery owner");
        }
        AnchorIdentity.requireProcess(owner.getOwnerId(), owner.getOwnerIncarnation());
        requireDigest(owner.getCertificateSha256());
        requireDigest(owner.getScopedRoleSha256());
    }

    private static void requireCoverageCaller(MetaBackupOwner owner, ByteString caller) {
        if (!owner.getCertificateSha256().equals(caller)) {
            throw new IllegalArgumentException("Coverage owner differs from original peer");
        }
    }

    private static Instant coverageInstant(AnchorInstant value) {
        Instant time = instant(value);
        if (time.getNano() % 1_000 != 0) {
            throw new IllegalArgumentException("Coverage instant exceeds microsecond precision");
        }
        return time;
    }

    private void requireCoverageStart(MetaCoverageExtensionStart start) {
        requireCoverageScope(start.getScopeRoute());
        requireDigest(start.getExpectedProgressSha256());
        requireLog(start.getStartedAt());
        boolean knownSlot = switch (start.getSlot()) {
            case META_COVERAGE_EXTENSION_SLOT_PAGE, META_COVERAGE_EXTENSION_SLOT_RECEIPT -> true;
            case META_COVERAGE_EXTENSION_SLOT_UNSPECIFIED, UNRECOGNIZED -> false;
        };
        if (!start.hasOriginal() || !start.hasOriginalOwner() || !start.hasAbsoluteDeadline()
                || !start.hasPriorObservedAt() || !start.hasPriorRequiredThrough()
                || !start.hasPriorRetainedThrough() || !start.hasRequiredThrough() || !knownSlot) {
            throw new IllegalArgumentException("Incomplete original coverage START");
        }
        requireCoverageOwner(start.getOriginalOwner());
        Instant observed = coverageInstant(start.getPriorObservedAt());
        Instant prior = instant(start.getPriorRequiredThrough());
        Instant retained = instant(start.getPriorRetainedThrough());
        Instant required = coverageInstant(start.getRequiredThrough());
        Instant deadline = coverageInstant(start.getAbsoluteDeadline());
        if (!observed.isBefore(prior) || !observed.isBefore(deadline)
                || retained.isBefore(prior) || retained.isBefore(deadline) || !required.isAfter(retained)) {
            throw new IllegalArgumentException("Invalid prior or next coverage retention horizon");
        }
    }

    private void requireCoverageScope(ReadRoute selected) {
        if (!selected.getClusterIncarnation().equals(route.getClusterIncarnation())
                || !selected.getGroupId().equals(route.getGroupId()) || selected.getScopeId().isEmpty()
                || !selected.hasOwnerEpoch() || selected.getOwnerEpoch() == 0
                || !selected.hasDirectoryRevision() || selected.getDirectoryRevision() == 0
                || !selected.hasAuthorityEpoch() || selected.getAuthorityEpoch() == 0) {
            throw new IllegalArgumentException("Coverage target is not a selected local root-group scope");
        }
    }

    private void requireProcess(String logical, String incarnation) {
        if (!logicalId.equals(logical) || !processIncarnation.equals(incarnation)) {
            throw invalid("Current root enrollment does not name this actual provider process");
        }
    }

    private void requireRoute(ReadRoute supplied) {
        if (!route.equals(supplied)) throw new IllegalArgumentException("Wrong configured backup authority route");
    }

    private static Instant instant(AnchorInstant value) {
        return MetaWireCodec.decodeInstant(value);
    }

    private static void requireDigest(ByteString value) {
        if (value.size() != 32 || value.equals(ZERO_DIGEST)) {
            throw new IllegalArgumentException("Invalid exact authority digest");
        }
    }

    private static void requireLog(RaftLogId value) {
        if (!value.hasTerm() || !value.hasNodeId() || !value.hasIndex() || value.getIndex() == 0) {
            throw invalid("Invalid full authority log identity");
        }
    }

    private static RuntimeException invalid(String message) {
        return Status.DATA_LOSS.withDescription(message).asRuntimeException();
    }
}
