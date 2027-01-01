package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.Genesis;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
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

    /** Independently signed ABI49 exact provider/source cohort of the same already enrolled Worker. */
    public record ExtentEnrollment(String acceptanceSha256, String inventorySha256, String cohort) {
        public ExtentEnrollment {
            if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(acceptanceSha256)
                    || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(inventorySha256)
                    || cohort == null || !cohort.matches("LANCE:(S3|OSS):BLOB_EXTENT_ABI49_V1:[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Invalid original extent Worker release");
            }
        }

        /** The locally installed role must match both entered signature and exact accepted source. */
        public void requireSource(AcceptedSourceSnapshotRef accepted, ByteString expectedAcceptanceSha256) {
            if (!ByteString.fromHex(acceptanceSha256).equals(expectedAcceptanceSha256)) {
                throw new IllegalStateException("Retained Blob extent Worker release differs from its entered proof");
            }
            requireExactSource(SourceSnapshotCodec.decodeExtent(accepted, accepted.getCatalog()));
        }

        /** Original write conversion may start from a legacy accepted parent; the scope remains identical. */
        public void requireStageSource(AcceptedSourceSnapshotRef accepted, boolean typed) {
            requireExactSource(typed ? SourceSnapshotCodec.decodeExtent(accepted, accepted.getCatalog())
                    : SourceSnapshotCodec.decode(accepted, accepted.getCatalog()));
        }

        /** Direct CREATE uses the same stable signed scope, without an accepted parent. */
        public void requireStageGenesis(Genesis creation) {
            requireExactSource(creation.datasetUri(), creation.stableScope().toByteArray());
        }

        private void requireExactSource(org.pangrova.connector.api.metadata.AcceptedSourceSnapshot source) {
            requireExactSource(source.datasetUri(), LanceBlobExtentProfile.sourceScope(source));
        }

        private void requireExactSource(String datasetUri, byte[] stableScope) {
            String prefix;
            if (datasetUri.startsWith("oss://")) {
                prefix = "LANCE:OSS:";
            } else if (datasetUri.startsWith("s3://")) {
                prefix = "LANCE:S3:";
            } else {
                throw new IllegalStateException("Original extent requires its signed object provider");
            }
            String expected = prefix + "BLOB_EXTENT_ABI49_V1:"
                    + java.util.HexFormat.of().formatHex(stableScope);
            if (!cohort.equals(expected)) {
                throw new IllegalStateException("Retained Blob extent differs from its signed Worker source");
            }
        }

        /** Verify the actual loaded Native inventory, never a caller supplied role token. */
        public void requireInventory(String advertised) {
            var inventory = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(advertised);
            if (!org.pangrova.common.crypto.Sha256Digests.matchesSha256(inventory.toByteArray(), inventorySha256)) {
                throw new IllegalStateException("Original extent read has no exact current Worker inventory");
            }
        }

        boolean oss() { return cohort.startsWith("LANCE:OSS:"); }
    }

    /** Only the trusted startup owner creates this independently witnessed registration. */
    public record Enrollment(String workerId, String inventorySha256, Optional<String> s3AcceptanceSha256,
            Optional<String> ossAcceptanceSha256, Optional<ExtentEnrollment> extent) {
        public Enrollment(String workerId, String acceptanceSha256, String inventorySha256) {
            this(workerId, inventorySha256, Optional.of(acceptanceSha256), Optional.empty(), Optional.empty());
        }

        public Enrollment(String workerId, String inventorySha256, Optional<String> s3AcceptanceSha256,
                Optional<String> ossAcceptanceSha256) {
            this(workerId, inventorySha256, s3AcceptanceSha256, ossAcceptanceSha256, Optional.empty());
        }

        public Enrollment {
            Objects.requireNonNull(s3AcceptanceSha256);
            Objects.requireNonNull(ossAcceptanceSha256);
            Objects.requireNonNull(extent);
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
            if (extent.filter(role -> !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                    role.inventorySha256(), inventorySha256)
                    || (role.oss() ? ossAcceptanceSha256.isEmpty() : s3AcceptanceSha256.isEmpty())).isPresent()) {
                throw new IllegalArgumentException("Extent Flight differs from the original enrolled Worker/provider");
            }
        }

        /** One additional signed role, never a substitute for the original provider enrollment. */
        public Enrollment withExtent(ExtentEnrollment role) {
            if (extent.isPresent()) throw new IllegalStateException("Original Blob extent Worker already enrolled");
            return new Enrollment(workerId, inventorySha256, s3AcceptanceSha256, ossAcceptanceSha256,
                    Optional.of(role));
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
    private final Optional<Enrollment> resultEnrollment;
    private final Optional<Enrollment> ossEnrollment;
    private final boolean s3ResultQualified;
    private final Optional<ExtentEnrollment> extentEnrollment;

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
        this.resultEnrollment = enrollment;
        this.ossEnrollment = enrollment.filter(Enrollment::ossResultQualified);
        this.s3ResultQualified = enrollment.map(Enrollment::s3ResultQualified).orElse(true);
        this.extentEnrollment = enrollment.flatMap(Enrollment::extent);
    }

    /** Only the real enrolled provider and loaded inventory may consume the signed Dataset flight task. */
    public TaskRequest prepareFlight(TaskRequest task, ByteString approval, WorkerCatalogRuntime catalogs) {
        var signed=org.pangrova.protocol.catalog.DatasetBlobFlightTask.require(task,approval);
        var original=resultEnrollment.orElseThrow(()->new SecurityException("No independent Flight enrollment"));
        var detail=RetainedBlobReadContract.directLeaf(task).orElseThrow();
        boolean oss=detail.getSelection().getAcceptedSnapshot().getDatasetUri().startsWith("oss://");
        var acceptance=(oss?original.ossAcceptanceSha256():original.s3AcceptanceSha256()).orElseThrow();
        if(!signed.release().equals(ByteString.copyFrom(java.util.HexFormat.of().parseHex(acceptance)))
                || !signed.inventory().equals(ByteString.copyFrom(java.util.HexFormat.of().parseHex(original.inventorySha256()))))
            throw new SecurityException("Original signed Flight release or loaded Worker inventory changed");
        return prepare(task,catalogs);
    }

    /** Resolve only the original local catalog after confirming the current physical task and held publication. */
    public TaskRequest prepare(TaskRequest original, WorkerCatalogRuntime catalogs) {
        var detail = RetainedBlobReadContract.directLeaf(original).orElseThrow();
        RetainedBlobResultProofWire.request(original, detail);
        requireCurrent(original);
        var accepted = detail.getSelection().getAcceptedSnapshot();
        boolean oss = accepted.getDatasetUri().startsWith("oss://");
        if (accepted.getClosureProfile() == LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK) {
            extentEnrollment.orElseThrow(() -> new IllegalStateException(
                    "Retained Blob extent result has no independently signed ABI49 Worker enrollment"))
                    .requireSource(accepted, detail.getExtentRoleSha256());
        }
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
            if (!storage.hasS3() || !NativeStorageScopeResolver.isUnqualifiedRoute(storage)) {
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
