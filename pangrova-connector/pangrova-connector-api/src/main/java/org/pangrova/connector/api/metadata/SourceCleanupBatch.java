package org.pangrova.connector.api.metadata;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;

import org.pangrova.common.api.annotation.Experimental;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

/** Exact registered object generations marked by the catalog; other versions of a key remain outside the batch. */
@Experimental
public record SourceCleanupBatch(String executionId, String fingerprint, String cleanupId,
        String datasetUri, List<SourceObjectPage.ObjectReference> objects, byte[] sha256,
        String exactRevisionScopeSha256, List<ExactObjectRevision> exactRevisions, String exactReceiptSha256) {
    public static final int MAX_EXACT_OBJECTS = 16;

    public SourceCleanupBatch(String executionId, String fingerprint, String cleanupId, String datasetUri,
            List<SourceObjectPage.ObjectReference> objects, byte[] sha256) {
        this(executionId, fingerprint, cleanupId, datasetUri, objects, sha256, "", List.of(), "");
    }
    public SourceCleanupBatch {
        objects = List.copyOf(objects);
        exactRevisions = List.copyOf(exactRevisions);
        sha256 = sha256.clone();
        if (executionId == null || executionId.isBlank() || !Sha256Digests.isSha256Hex(fingerprint)
                || cleanupId == null || !cleanupId.matches("[0-9a-f]{32}") || datasetUri == null || datasetUri.isBlank()
                || objects.isEmpty() || objects.size() > SourceObjectPage.MAX_PAGE_OBJECTS
                || !MessageDigest.isEqual(sha256, SourceObjectPage.digest(objects))) {
            throw new IllegalArgumentException("Invalid authoritative object cleanup batch");
        }
        AcceptedSourceSnapshot.requireRevisionScope(datasetUri, exactRevisionScopeSha256);
        requireExactReceipt(executionId, fingerprint, cleanupId, datasetUri, objects,
                exactRevisionScopeSha256, exactRevisions, exactReceiptSha256);
        String previous = "";
        for (var object : objects) {
            if (object.relativePath().compareTo(previous) <= 0) {
                throw new IllegalArgumentException("Cleanup objects are not exact ordered identities");
            }
            previous = object.relativePath();
        }
    }
    private static void requireExactReceipt(String executionId, String fingerprint, String cleanupId,
            String datasetUri, List<SourceObjectPage.ObjectReference> objects, String scope,
            List<ExactObjectRevision> revisions, String receipt) {
        if (scope.isEmpty()) {
            if (!receipt.isEmpty() || !revisions.isEmpty()
                    || objects.stream().anyMatch(object -> !object.winnerChecksumSha256().isEmpty())) {
                throw new IllegalArgumentException("Legacy cleanup cannot adopt a typed byte receipt");
            }
        } else if (objects.size() > MAX_EXACT_OBJECTS || revisions.size() != objects.size()
                || !typedMembersMatch(scope, objects, revisions)
                || !Sha256Digests.equalSha256(exactDigest(executionId, fingerprint, cleanupId, datasetUri,
                    scope, objects, revisions), receipt)) {
            throw new IllegalArgumentException("Typed cleanup requires the complete original winner byte receipt");
        }
    }

    private static boolean typedMembersMatch(String scope, List<SourceObjectPage.ObjectReference> objects,
            List<ExactObjectRevision> revisions) {
        for (int i = 0; i < objects.size(); i++) {
            var object = objects.get(i);
            var revision = revisions.get(i);
            if (object.winnerChecksumSha256().isEmpty() || revision.provider() != StorageType.S3
                    || !revision.scopeSha256().equals(scope) || !revision.versionId().equals(object.s3VersionId())
                    || revision.sizeBytes() != object.sizeBytes()
                    || !revision.objectKey().endsWith("/" + object.relativePath())) return false;
        }
        return true;
    }

    /** Independent typed cleanup proof; legacy Native membership digest remains byte-for-byte unchanged. */
    public static String exactDigest(String executionId, String fingerprint, String cleanupId, String datasetUri,
            String scope, List<SourceObjectPage.ObjectReference> objects, List<ExactObjectRevision> revisions) {
        var digest = Sha256Digests.sha256();
        for (String field : List.of("pangrova-managed-source-cleanup-v1", executionId, fingerprint,
                cleanupId, datasetUri, scope)) {
            updateField(digest, field);
        }
        if (objects.size() != revisions.size()) {
            throw new IllegalArgumentException("Each cleanup object requires its exact stored revision");
        }
        for (int i = 0; i < objects.size(); i++) {
            var object = objects.get(i);
            var revision = revisions.get(i);
            digest.update(SourceObjectPage.proof(object));
            for (String field : List.of(revision.provider().name(), revision.scopeSha256(), revision.objectKey(),
                    revision.versionId(), Long.toString(revision.sizeBytes()), object.winnerChecksumSha256())) {
                updateField(digest, field);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void updateField(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    @Override public byte[] sha256() { return sha256.clone(); }
}
