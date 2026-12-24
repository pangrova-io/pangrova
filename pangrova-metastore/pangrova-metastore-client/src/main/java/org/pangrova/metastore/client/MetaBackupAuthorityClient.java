package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.MetaBackupAdmitPutRequest;
import org.pangrova.protocol.meta.v1.MetaBackupAdmitPutResponse;
import org.pangrova.protocol.meta.v1.MetaBackupAuthorityObservation;
import org.pangrova.protocol.meta.v1.MetaBackupAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityFrame;
import org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityHeader;
import org.pangrova.protocol.meta.v1.MetaBackupCapturedAuthorityObservation;
import org.pangrova.protocol.meta.v1.MetaBackupWitnessChunk;
import org.pangrova.protocol.meta.v1.MetaBackupOperationAuthorityServiceGrpc;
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
    public static final long MAX_CAPTURED_WITNESS_BYTES = 269_485_865L;
    private static final int WITNESS_CHUNK_BYTES = 64 * 1024;
    private static final MethodDescriptor<MetaBackupAuthorityRequest, MetaBackupAuthorityObservation> READ =
            MetaWireCodec.strict(MetaBackupOperationAuthorityServiceGrpc.getReadCurrentBackupAuthorityMethod(),
                    MetaBackupAuthorityObservation.parser(), MAX_FRAME);
    private static final MethodDescriptor<MetaBackupCapturedAuthorityFrame, MetaBackupCapturedAuthorityObservation>
            READ_CAPTURED =
            MetaWireCodec.strict(MetaBackupOperationAuthorityServiceGrpc.getReadCurrentCapturedBackupAuthorityMethod(),
                    MetaBackupCapturedAuthorityObservation.parser(), MAX_FRAME);
    private static final MethodDescriptor<MetaBackupAdmitPutRequest, MetaBackupAdmitPutResponse> ADMIT =
            MetaWireCodec.strict(MetaBackupOperationAuthorityServiceGrpc.getAdmitBackupPutMethod(),
                    MetaBackupAdmitPutResponse.parser(), MAX_FRAME);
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
        this.route = CurrentAnchorReplyCodec.encodeRoute(route);
        if (!ByteString.copyFromUtf8("system/root-directory/v1").equals(this.route.getScopeId())) {
            throw new IllegalArgumentException("Backup provider requires the canonical root scope");
        }
    }

    /** Fresh original scoped read authorization. This reply cannot admit a PUT. */
    public MetaBackupAuthorityObservation read(MetaBackupAuthorityRequest request, MetaCallDeadline deadline) {
        return readSelected(request, deadline);
    }

    /** Send the same exact bounded spool each time; never materialize the witness in one message. */
    public MetaBackupAuthorityObservation readCaptured(MetaBackupAuthorityRequest request, long witnessBytes,
            ByteString witnessSha256, InputStream original, MetaCallDeadline deadline) throws IOException {
        requireDigest(request.getOriginalPeerCertificateSha256());
        requireDigest(witnessSha256);
        MetaWireCodec.requireKnown(request);
        if (!request.hasRead() || request.getRead().hasCapturedWitness() == request.getRead().hasCapturedCustody()
                || witnessBytes < 0 || witnessBytes > MAX_CAPTURED_WITNESS_BYTES
                || request.getRead().hasCapturedWitness() != (witnessBytes > 0)) {
            throw new IllegalArgumentException("Invalid exact captured witness framing");
        }
        requireRoute(request.getRead().getRoute());
        Instant absolute = instant(request.getRead().getAbsoluteDeadline());
        deadline.limit(absolute);
        var header = MetaBackupCapturedAuthorityHeader.newBuilder().setRequest(request)
                .setWitnessBytes(witnessBytes).setWitnessSha256(witnessSha256).build();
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
            var sha = org.pangrova.common.crypto.Sha256Digests.sha256();
            long offset = 0;
            byte[] buffer = new byte[WITNESS_CHUNK_BYTES];
            while (offset < witnessBytes) {
                deadline.requireLive();
                int count = original.read(buffer, 0, (int) Math.min(buffer.length, witnessBytes - offset));
                if (count <= 0) throw new IOException("Captured witness spool ended early");
                sha.update(buffer, 0, count);
                if (!call.write(MetaBackupCapturedAuthorityFrame.newBuilder()
                        .setChunk(MetaBackupWitnessChunk.newBuilder().setOffset(offset)
                                .setData(ByteString.copyFrom(buffer, 0, count))).build(),
                        deadline.remainingNanos(), TimeUnit.NANOSECONDS)) {
                    call.read(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
                    throw invalid("Captured authority closed before complete witness");
                }
                offset += count;
            }
            if (original.read() != -1 || !MessageDigest.isEqual(sha.digest(), witnessSha256.toByteArray())) {
                throw new IOException("Captured witness spool differs from original verified framing");
            }
            call.halfClose();
            var response = call.read(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            if (response == null || !response.hasObservation() || !response.hasWitnessBytes()
                    || response.getWitnessBytes() != witnessBytes
                    || !MessageDigest.isEqual(response.getWitnessSha256().toByteArray(), witnessSha256.toByteArray())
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

    private MetaBackupAuthorityObservation readSelected(MetaBackupAuthorityRequest request, MetaCallDeadline deadline) {
        if (request.hasRead() && (request.getRead().hasCapturedWitness() || request.getRead().hasCapturedCustody())) {
            throw new IllegalArgumentException("Wrong exact backup authority method");
        }
        requireDigest(request.getOriginalPeerCertificateSha256());
        MetaWireCodec.requireKnown(request);
        var absolute = switch (request.getOperationCase()) {
            case PREFLIGHT -> {
                requireRoute(request.getPreflight().getClaim().getRoute());
                yield instant(request.getPreflight().getClaim().getAbsoluteDeadline());
            }
            case VERIFY -> {
                requireRoute(request.getVerify().getStarted().getClaim().getRoute());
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
                requireRoute(request.getPreviewPut().getClaim().getRoute());
                if (!request.getPreviewPut().hasStartedAt()) {
                    throw new IllegalArgumentException("Missing original START");
                }
                requireLog(request.getPreviewPut().getStartedAt());
                yield instant(request.getPreviewPut().getClaim().getAbsoluteDeadline());
            }
            case OPERATION_NOT_SET -> throw new IllegalArgumentException("Missing exact backup operation");
        };
        deadline.limit(absolute);
        return requireObservation(request, unary(READ, request, deadline, MAX_FRAME), absolute, deadline);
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
            default -> null;
        };
        if (minimum != null) {
            requireLog(minimum);
            if (!minimum.equals(result.getObservedApplied()) && !later(minimum, result.getObservedApplied())) {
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
        requireRoute(request.getStarted().getClaim().getRoute());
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
        var result = unary(ADMIT, request, deadline, MAX_FRAME);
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
        if (!later(admission.getStartedAt(), admission.getAdmittedAt())
                || !later(observation.getObservedApplied(), admission.getAdmittedAt())) {
            throw invalid("Original backup admission did not advance full log identity");
        }
        Instant expires = instant(result.getExpiresAt());
        if (expires.isAfter(absolute)) throw invalid("Backup admission extended the original deadline");
        deadline.limit(expires);
        return result;
    }

    private <Q extends com.google.protobuf.Message, S extends com.google.protobuf.Message> S unary(
            MethodDescriptor<Q, S> method, Q request, MetaCallDeadline deadline, int frameBound) {
        if (request.getSerializedSize() > frameBound) {
            throw new IllegalArgumentException("Backup authority frame bound");
        }
        var response = ClientCalls.blockingUnaryCall(channel, method, CallOptions.DEFAULT
                .withDeadlineAfter(deadline.remainingNanos(), TimeUnit.NANOSECONDS), request);
        deadline.requireLive();
        return response;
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
        return CurrentAnchorReplyCodec.decodeInstant(value);
    }

    private static void requireDigest(ByteString value) {
        if (value.size() != 32) throw new IllegalArgumentException("Invalid exact authority digest");
    }

    private static void requireLog(RaftLogId value) {
        if (!value.hasTerm() || !value.hasNodeId() || !value.hasIndex() || value.getIndex() == 0) {
            throw invalid("Invalid full authority log identity");
        }
    }

    private static boolean later(RaftLogId earlier, RaftLogId later) {
        int term = Long.compareUnsigned(later.getTerm(), earlier.getTerm());
        return Long.compareUnsigned(later.getIndex(), earlier.getIndex()) > 0
                && (term > 0 || term == 0 && Long.compareUnsigned(later.getNodeId(), earlier.getNodeId()) >= 0);
    }

    private static RuntimeException invalid(String message) {
        return Status.DATA_LOSS.withDescription(message).asRuntimeException();
    }
}
