package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.RetainedBlobReadContract;
import org.pangrova.protocol.http.RetainedBlobResultProof;
import org.pangrova.protocol.rest.task.RetainedBlobResultProofWire;
import org.pangrova.protocol.v2.QualifiedLanceRetainedBlobResult;
import org.pangrova.protocol.v2.RetainedBlobReadDetail;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Objects;
import java.util.Optional;

/** Lends local storage to one original retained Blob result only after independent read-owner confirmation. */
@Internal
public final class NativeRetainedBlobResultQualification {
    @FunctionalInterface
    public interface HeldReadOwner {
        RetainedBlobResultProof requireHeldRead(TaskRequest original, RetainedBlobReadDetail selection);
    }

    /** Only the trusted startup owner creates this independently witnessed registration. */
    public record Enrollment(String workerId, String inventorySha256, Optional<String> s3AcceptanceSha256,
            Optional<String> ossAcceptanceSha256) {
        public Enrollment(String workerId, String acceptanceSha256, String inventorySha256) {
            this(workerId, inventorySha256, Optional.of(acceptanceSha256), Optional.empty());
        }

        public Enrollment {
            Objects.requireNonNull(s3AcceptanceSha256);
            Objects.requireNonNull(ossAcceptanceSha256);
            if (workerId == null || !workerId.matches("[A-Za-z0-9._-]{1,128}")
                    || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(inventorySha256)
                    || (s3AcceptanceSha256.isEmpty() && ossAcceptanceSha256.isEmpty())
                    || s3AcceptanceSha256.filter(value ->
                            !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(value)).isPresent()
                    || ossAcceptanceSha256.filter(value ->
                            !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(value)).isPresent()
                    || (s3AcceptanceSha256.isPresent() && s3AcceptanceSha256.equals(ossAcceptanceSha256))) {
                throw new IllegalArgumentException("Original Blob Flight requires its independently qualified Worker");
            }
        }

        boolean s3ResultQualified() { return s3AcceptanceSha256.isPresent(); }

        boolean ossResultQualified() { return ossAcceptanceSha256.isPresent(); }

        /** Bind this evidence to the running independently loaded inventory, never a task-provided digest. */
        public void requireInventory(String actualWorker, String advertised) {
            var inventory =
                    org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(advertised);
            if (!workerId.equals(actualWorker)
                    || !org.pangrova.common.crypto.Sha256Digests.matchesSha256(
                            inventory.toByteArray(), inventorySha256)) {
                throw new IllegalStateException("Retained Blob Flight has no exact current Worker inventory");
            }
        }
    }

    private final CurrentOwner current;
    private final HeldReadOwner held;
    private final Optional<Enrollment> ossEnrollment;
    private final boolean s3ResultQualified;

    /** Installed only for the dedicated, trusted Native Blob result deployment cohort. */
    public NativeRetainedBlobResultQualification(CurrentOwner current, HeldReadOwner held) {
        this(current, held, Optional.empty());
    }

    /** Startup conveys the explicitly enrolled provider; URI alone is never admission. */
    public NativeRetainedBlobResultQualification(CurrentOwner current, HeldReadOwner held,
            Enrollment enrollment) {
        this(current, held, Optional.of(enrollment));
    }

    private NativeRetainedBlobResultQualification(CurrentOwner current, HeldReadOwner held,
            Optional<Enrollment> enrollment) {
        this.current = Objects.requireNonNull(current);
        this.held = Objects.requireNonNull(held);
        this.ossEnrollment = enrollment.filter(Enrollment::ossResultQualified);
        this.s3ResultQualified = enrollment.map(Enrollment::s3ResultQualified).orElse(true);
    }

    /** Resolve only the original local catalog after confirming the current physical task and held publication. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        var detail = RetainedBlobReadContract.directLeaf(original).orElseThrow();
        RetainedBlobResultProofWire.request(original, detail);
        requireCurrent(original);
        var accepted = detail.getSelection().getAcceptedSnapshot();
        boolean oss = accepted.getDatasetUri().startsWith("oss://");
        if (!oss && !s3ResultQualified) {
            throw new IllegalArgumentException("Retained Blob result has no independent S3 Worker enrollment");
        }
        if (oss && ossEnrollment.isEmpty()) {
            throw new IllegalArgumentException("Retained Blob result has no independent OSS Worker enrollment");
        }
        var expected = RetainedBlobResultProofWire.facts(detail);
        var proof = held.requireHeldRead(original, detail);
        if (!expected.equals(proof)) throw new IllegalStateException("Original retained Blob read is not confirmed");
        RetainedBlobReadContract.requireSelectedTask(original, proof.getDatasetManifestSha256(), accepted.getCatalog());
        var marker = QualifiedLanceRetainedBlobResult.newBuilder()
                .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original)))
                .setDetailSha256(proof.getDetailSha256()).setDatasetManifestSha256(proof.getDatasetManifestSha256())
                .setExactRevisionScopeSha256(proof.getExactRevisionScopeSha256()).build();
        if (oss) {
            try (var lease = catalogs.leaseQualifiedRetainedOssBlobResult(accepted, original.getSecurity(),
                    marker, ossEnrollment.orElseThrow().workerId())) {
                lease.requireDatasetLocation(accepted.getDatasetUri());
                confirmCurrentProof(original, detail, proof);
                return original.toBuilder().addWorkerLocalStorageBindings(lease.storageBinding()).build();
            }
        }
        try (var lease = catalogs.leaseControl(accepted.getCatalog(), original.getSecurity(), Optional.empty())) {
            var storage = lease.storageBinding();
            if (!storage.hasS3() || storage.hasOss() || storage.hasOrdinaryOssWritePolicy()
                    || storage.hasQualifiedLanceOssBlobRead() || storage.hasQualifiedLanceOssBlobWrite()
                    || storage.hasQualifiedLanceScalarRead() || storage.hasQualifiedLanceOfficialIndexRead()
                    || storage.hasQualifiedLanceRealtimeHistoryRead() || storage.hasQualifiedLanceOssSelectedRead()
                    || storage.hasQualifiedPaimonOssLogicalRead() || storage.hasQualifiedIcebergEqualityRead()
                    || storage.hasQualifiedNativeIndexOutput() || storage.getQualifiedNativeIndexReadsCount() != 0
                    || storage.hasQualifiedLanceRetainedBlobResult()) {
                throw new IllegalArgumentException("Retained Blob result requires its read-only S3 deployment");
            }
            lease.requireDatasetLocation(accepted.getDatasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(accepted, storage);
            confirmCurrentProof(original, detail, proof);
            return original.toBuilder().addWorkerLocalStorageBindings(
                    storage.toBuilder().setQualifiedLanceRetainedBlobResult(marker)).build();
        }
    }

    /** Revalidate the local owner on both sides of the possibly blocking confirmation. */
    void confirmCurrentProof(TaskRequest original, RetainedBlobReadDetail detail, RetainedBlobResultProof proof) {
        requireCurrent(original);
        if (!proof.equals(held.requireHeldRead(original, detail))) {
            throw new IllegalStateException("Original retained Blob proof changed during admission");
        }
        // A confirmed reply is not permission to attach storage after the local owner retired.
        requireCurrent(original);
    }

    private void requireCurrent(TaskRequest request) {
        current.verifyCurrentOwner(request.getAttempt());
        if (!current.workerExecutionIdentity().toProto().equals(request.getAttempt().getWorkerExecutionIdentity())
                || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original retained Blob task belongs to a different or expired Worker");
        }
    }
}
