package org.pangrova.protocol.storage;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TabularOutputCohort;

import java.net.URI;
import java.util.Objects;

/** Validates the exact byte receipt of an independently qualified Native index write. */
public final class NativeIndexOutputStorageContract {
    private NativeIndexOutputStorageContract() {}

    /**
     * Freeze the deployment-owned staging authority into the already derived index attempt.
     * Only a trusted runtime that has admitted this storage deployment may call this;
     * the original attempt root must come from the existing Native index artifact layout.
     */
    public static ArtifactWriteBinding freezeOriginalAttempt(String tenantId, String originalAttemptRoot,
            ArtifactStorageAuthority admittedStorage, ArtifactWriteBinding boundIndexAttempt) {
        Objects.requireNonNull(admittedStorage, "admittedStorage");
        Objects.requireNonNull(boundIndexAttempt, "boundIndexAttempt");
        if (boundIndexAttempt.hasStorageAuthority() || originalAttemptRoot == null
                || !originalAttemptRoot.equals(boundIndexAttempt.getStagingUri())
                || !originalAttemptRoot.equals(admittedStorage.getRootUri())) {
            throw invalidBinding();
        }
        var frozen = boundIndexAttempt.toBuilder().setStorageAuthority(admittedStorage).build();
        requireOriginalBinding(tenantId, frozen, tenantId, frozen);
        return frozen;
    }

    /** Freeze the versioned index output before the original scheduler issues a page attempt. */
    public static ArtifactWriteBinding freezeOriginalTemplate(String tenantId, String originalAttemptRoot,
            ArtifactStorageAuthority admittedStorage, ArtifactWriteBinding unboundIndex) {
        if (tenantId == null || tenantId.isBlank() || originalAttemptRoot == null
                || unboundIndex.hasStorageAuthority() || !unboundIndex.getExpectedSourceObjectIdsList().isEmpty()
                || unboundIndex.getPublicationFencingToken() != 0 || !unboundIndex.getIdempotencyKey().isEmpty()
                || !unboundIndex.getWorkUnitId().isEmpty() || !unboundIndex.getOutputScopeId().isEmpty()
                || unboundIndex.getWorkKind() != ArtifactWorkKind.ARTIFACT_WORK_KIND_UNSPECIFIED
                || !originalAttemptRoot.equals(unboundIndex.getStagingUri())
                || !originalAttemptRoot.equals(admittedStorage.getRootUri())) {
            throw invalidBinding();
        }
        var frozen = unboundIndex.toBuilder().setStorageAuthority(admittedStorage).build();
        requireStorage(frozen);
        return frozen;
    }

    /**
     * The caller supplies the original bound attempt from its trusted task owner,
     * not from a report or an untrusted request. This check does not enroll a role
     * or grant access to a provider, and is not applied to legacy index output.
     */
    public static StorageType requireOriginalBinding(String originalTenant, ArtifactWriteBinding original,
            String workerTenant, ArtifactWriteBinding target) {
        Objects.requireNonNull(original, "original");
        Objects.requireNonNull(target, "target");
        if (originalTenant == null || originalTenant.isBlank() || !originalTenant.equals(workerTenant)
                || !original.equals(target) || !nativeIndexWork(target.getWorkKind())
                || target.getIdempotencyKey().isBlank() || target.getWorkUnitId().isBlank()
                || target.getPublicationFencingToken() <= 0) {
            throw invalidBinding();
        }
        return requireStorage(target);
    }

    private static StorageType requireStorage(ArtifactWriteBinding target) {
        if (!target.getUnknownFields().asMap().isEmpty()
                || (!target.getArtifactType().equals("TEXT_INDEX") && !target.getArtifactType().equals("VECTOR_INDEX"))
                || target.getExecutionKind() != ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD
                || target.getArtifactId().isBlank() || target.getGeneration().isBlank()
                || target.getSourceId().isBlank() || target.getSourceSnapshot().isBlank()
                || !target.hasStorageAuthority()
                || target.getTabularOutputCohort() != TabularOutputCohort.TABULAR_OUTPUT_COHORT_UNSPECIFIED
                || target.hasTabularOutputSchema() || target.getIncludeTabularArrowSchemaIpc()
                || target.getTabularOutputLogicalTypesCount() != 0
                || target.hasVerifiedMultipart() || !target.getEncryptionKeyRef().isEmpty()) {
            throw invalidBinding();
        }
        var authority = target.getStorageAuthority();
        if (authority.getExactRevisionScopeSha256().size() != 32
                || !target.getStagingUri().equals(authority.getRootUri())
                || !canonicalRoot(target.getStagingUri())) {
            throw invalidBinding();
        }
        return ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority)
                .orElseThrow(NativeIndexOutputStorageContract::invalidBinding);
    }

    public static ExactObjectRevision requireOriginalReceipt(String originalTenant, ArtifactWriteBinding original,
            String workerTenant, ArtifactWriteBinding target, ArtifactObject object) {
        requireOriginalBinding(originalTenant, original, workerTenant, target);
        return requireReceiptForPage(target, target.getWorkUnitId(), target.getPublicationFencingToken(), object);
    }

    /** The caller provides the frozen graph output and the backend-validated original page fence. */
    public static ExactObjectRevision requireReceiptForPage(ArtifactWriteBinding target,
            String originalPageId, long originalFence, ArtifactObject object) {
        StorageType provider = requireStorage(target);
        if (originalPageId == null || originalPageId.isBlank() || originalFence <= 0) {
            throw invalidBinding();
        }
        String pageRoot = target.getStagingUri() + "/attempt-"
                + Sha256Digests.sha256Hex(originalPageId + ":" + originalFence) + "/";
        if (!object.hasExactRevision() || !object.getUnknownFields().asMap().isEmpty()
                || object.getSizeBytes() <= 0
                || object.getSizeBytes() > ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES
                || object.getChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || object.getChecksum().getDigest().size() != 32
                || !object.getEncryptionKeyRef().equals(target.getEncryptionKeyRef())
                || !object.getOpaqueUri().startsWith(pageRoot) || object.getOpaqueUri().equals(pageRoot)
                || !ArtifactStorageAuthorityContract.contains(
                        target.getStorageAuthority(), object.getOpaqueUri(), false)) {
            throw new IllegalArgumentException("Native index output lacks its original exact byte receipt");
        }
        var revision = ArtifactStorageAuthorityContract
                .requireQualifiedTypedRevision(target.getStorageAuthority(), object).orElseThrow();
        if (revision.provider() != provider) {
            throw new IllegalArgumentException("Native index output provider differs from its original authority");
        }
        return revision;
    }

    private static boolean canonicalRoot(String value) {
        URI uri = URI.create(value);
        String path = uri.getRawPath();
        return uri.getHost() != null && uri.getUserInfo() == null && uri.getPort() == -1
                && uri.getQuery() == null && uri.getFragment() == null && uri.normalize().equals(uri)
                && path != null && path.length() > 1 && path.equals(uri.getPath())
                && !path.contains("//") && !path.endsWith("/");
    }

    private static boolean nativeIndexWork(ArtifactWorkKind kind) {
        return kind == ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP
                || kind == ArtifactWorkKind.ARTIFACT_WORK_KIND_DEPENDENCY_REDUCE
                || kind == ArtifactWorkKind.ARTIFACT_WORK_KIND_GENERATION_FINALIZE;
    }

    private static IllegalArgumentException invalidBinding() {
        return new IllegalArgumentException(
                "Native index write differs from its independently qualified original task");
    }
}
