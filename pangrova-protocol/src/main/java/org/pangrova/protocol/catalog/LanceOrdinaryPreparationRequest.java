package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.security.DigestOutputStream;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Private original preparation request facts projected into the canonical Catalog domain. */
@Internal
public final class LanceOrdinaryPreparationRequest {
    public static final int MAX_REQUEST_BYTES = 2 * 1024 * 1024;
    private final PrepareDistributedWriteRequest request;

    private LanceOrdinaryPreparationRequest(PrepareDistributedWriteRequest request) {
        this.request = Objects.requireNonNull(request);
    }

    public static LanceOrdinaryPreparationRequest from(PrepareDistributedWriteRequest request) {
        return new LanceOrdinaryPreparationRequest(request);
    }

    /** Match the transport-authenticated existing Worker identity. */
    public Authenticated authenticated(WorkerExecutionIdentity worker) {
        if (!worker.toProto().equals(request.getOrdinaryTargetWorker())) {
            throw new SecurityException("Ordinary preparation differs from its authenticated original Worker");
        }
        return new Authenticated(this);
    }

    public static final class Authenticated {
        private final LanceOrdinaryPreparationRequest original;

        private Authenticated(LanceOrdinaryPreparationRequest original) { this.original = original; }
        public LanceOrdinaryPreparationRequest original() { return original; }
    }

    public String executionId() { return request.getExecutionId(); }
    public String fingerprint() { return request.getCommitFingerprint(); }
    public String invocationId() { return request.getInvocationId(); }
    public String workerId() { return request.getOrdinaryTargetWorkerId(); }
    public String workerDomain() {
        return WorkerExecutionIdentity.from(request.getOrdinaryTargetWorker()).admissionDomainId();
    }
    public String workerIncarnation() {
        return WorkerExecutionIdentity.from(request.getOrdinaryTargetWorker()).incarnationId();
    }
    public LanceOrdinaryFileAuthority.FrozenStageCatalog frozenCatalog() {
        return LanceOrdinaryFileAuthority.FrozenStageCatalog.from(catalog());
    }

    public org.pangrova.protocol.v2.CatalogExecutionBinding catalog() {
        return request.getOutputBinding().getLance().getCatalog();
    }

    /** Rechecks the exact retained Stage authority and physical Worker at issuance and replay. */
    public void requireFrozenStage(java.util.Optional<LanceOrdinaryFileAuthority.FrozenStagePreparation> expected) {
        if (request.hasFrozenStageProjection() != expected.isPresent()
                || expected.filter(stage -> !stage.projection().equals(request.getFrozenStageProjection())
                        || !stage.workerId().equals(workerId())
                        || !stage.worker().toProto().equals(request.getOrdinaryTargetWorker())).isPresent()) {
            throw new SecurityException("Ordinary preparation differs from the original frozen Stage projection");
        }
    }

    /** A Stage candidate must carry the actual Native reread witness in its joined receipt. */
    public void requireObservedProjection(LanceOrdinaryFinalObjects.Candidate candidate) {
        var expected = request.getFrozenStageProjection().getPhysicalProjectionSha256();
        var actual = candidate.observedStageProjection();
        if (!java.security.MessageDigest.isEqual(expected.toByteArray(), actual.toByteArray())) {
            throw new SecurityException("Joined SDK response differs from its original frozen Stage projection");
        }
    }

    /** Digests the original request before the catalog assigns its invocation ID. */
    public byte[] digest() {
        var digest = Sha256Digests.sha256();
        try (var stream = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            request.toBuilder().clearInvocationId().build().writeTo(stream);
            return digest.digest();
        } catch (IOException failed) {
            throw new UncheckedIOException(failed);
        }
    }

    public record Intent(String queryId, String commitFingerprint, String tenantId, String principal,
            byte[] writeOutputBinding, boolean pendingWithoutPublication, String ownerId, String ownerIncarnation,
            long executionFencingToken, List<byte[]> fragments) {
        public Intent {
            writeOutputBinding = writeOutputBinding.clone();
            fragments = fragments.stream().map(byte[]::clone).toList();
        }
        @Override public byte[] writeOutputBinding() { return writeOutputBinding.clone(); }
        @Override public List<byte[]> fragments() { return fragments.stream().map(byte[]::clone).toList(); }
    }

    /** Validate the exact retained write intent and its original scope. */
    public void requireOriginal(SourcePublicationReservation reservation, Intent intent, ExecutionAnchor owner) {
        var base = reservation.base();
        var selected = request.getReservation();
        var output = request.getOutputBinding();
        if (request.getSerializedSize() > MAX_REQUEST_BYTES
                || !request.getUnknownFields().asMap().isEmpty() || !request.hasOrdinaryTargetWorker()
                || request.getOrdinaryTargetWorkerId().isBlank() || !request.hasReservation() || !output.hasLance()
                || !request.getExecutionId().equals(intent.queryId())
                || !request.getCommitFingerprint().equals(intent.commitFingerprint())
                || !intent.tenantId().equals(request.getSecurity().getTenantId())
                || !intent.principal().equals(request.getSecurity().getPrincipal())
                || !Arrays.equals(intent.writeOutputBinding(), output.toByteArray())
                || !intent.pendingWithoutPublication()
                || request.getObjectPageIndex() != 0 || !request.getAfterObjectPath().isEmpty()
                || request.getControlEpoch() <= 0 || request.getDeadlineEpochMs() <= System.currentTimeMillis()
                || request.getDeadlineEpochMs() > owner.expiresAt().toEpochMilli()
                || !ownerIdentity(owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken())
                        .equals(request.getExecutionOwner())
                || !ownerIdentity(intent.ownerId(), intent.ownerIncarnation(), intent.executionFencingToken())
                        .equals(request.getIntentExecutionOwner())) {
            throw new SecurityException("Ordinary preparation differs from its original pending write and owner");
        }
        WorkerExecutionIdentity.from(request.getOrdinaryTargetWorker());
        var expectedBase = reservation.baseSnapshot().map(value -> SourceSnapshotCodec.encode(value,
                output.getLance().getCatalog())).orElse(AcceptedSourceSnapshotRef.getDefaultInstance());
        if (!selected.getTenantId().equals(base.key().tenant()) || !selected.getTableId().equals(base.tableId())
                || selected.getTableGeneration() != base.generation()
                || selected.hasBaseSnapshot() != reservation.baseSnapshot().isPresent()
                || output.getLance().hasBaseSnapshot() != selected.hasBaseSnapshot()
                || !selected.getBaseSnapshot().equals(expectedBase)
                || !output.getLance().getBaseSnapshot().equals(expectedBase)
                || !selected.getManifestRelativePath().equals(reservation.manifestRelativePath())
                || !HexFormat.of().formatHex(selected.getExactRevisionScopeSha256().toByteArray())
                        .equals(reservation.exactRevisionScopeSha256())) {
            throw new SecurityException("Ordinary preparation differs from its original exact reserved source");
        }
        requireWinners(request, intent);
    }

    private static void requireWinners(PrepareDistributedWriteRequest request, Intent intent) {
        var original = intent.fragments();
        if (request.getFragmentsCount() != original.size()) {
            throw new SecurityException("Ordinary preparation differs from its retained elected cohort");
        }
        for (int index = 0; index < original.size(); index++) {
            var supplied = request.getFragments(index);
            if (!supplied.getUnknownFields().asMap().isEmpty()
                    || !Arrays.equals(original.get(index), supplied.getCommitMetadata().toByteArray())
                    || !ProtocolChecksums.sha256(original.get(index)).equals(supplied.getSha256())) {
                throw new SecurityException("Ordinary preparation differs from its original durable winner bytes");
            }
            try {
                if (!LanceWriteFragment.parseFrom(original.get(index)).getTaskAttempt().equals(
                        supplied.getTaskAttempt())) {
                    throw new SecurityException("Ordinary preparation differs from its original winner attempt");
                }
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Malformed original ordinary write winner", malformed);
            }
        }
    }

    private static ExecutionOwnerIdentity ownerIdentity(String id, String incarnation, long token) {
        return ExecutionOwnerIdentity.newBuilder().setOwnerId(id).setOwnerIncarnation(incarnation)
                .setFencingToken(token).build();
    }
}
