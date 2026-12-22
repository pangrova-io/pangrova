package org.pangrova.protocol.stage;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Exact query task binding; only the already authorized Coordinator may issue it into the durable journal. */
@Internal
public record RetainedStageFileAdmission(TaskAdmissionSealRequest seal, Identity identity) {
    public RetainedStageFileAdmission {
        Objects.requireNonNull(seal);
        Objects.requireNonNull(identity);
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        if (!seal.getAttempt().hasWorkerExecutionIdentity()
                || !checksum(seal, identity).equals(seal.getCanonicalRequestChecksum())) {
            throw new IllegalArgumentException("Retained Stage FILE seal differs from the original selected row");
        }
    }

    /** Contains neither a read credential nor an implicit permission; provider identity is server-selected. */
    public record Identity(SourceCatalogDeployment deployment, SourceTableKey table,
            SourceRetentionIdentity snapshot, String field, UUID filePublication, String locatorSha256,
            String contentSha256, ExactObjectRevision revision, long offset, int bytes) {
        public Identity {
            Objects.requireNonNull(deployment);
            Objects.requireNonNull(table);
            Objects.requireNonNull(snapshot);
            Objects.requireNonNull(filePublication);
            Objects.requireNonNull(revision);
            Sha256Digests.requireSha256(locatorSha256, "original Stage FILE locator");
            Sha256Digests.requireSha256(contentSha256, "original Stage FILE content");
            if (field == null || field.isBlank() || field.length() > 1024
                    || offset < 0 || bytes <= 0 || bytes > RetainedStageFileWindow.MAX_BYTES
                    || offset > revision.sizeBytes() - bytes) {
                throw new IllegalArgumentException("Retained Stage FILE range exceeds the original extent");
            }
        }

        @Override public String toString() { return "RetainedStageFileAdmission.Identity[identity=REDACTED]"; }
    }

    /** Derives the opaque Worker request from the sealed original, never from user-supplied range fields. */
    public RetainedStageFileWindow window(UUID event) {
        return new RetainedStageFileWindow(event,
                HexFormat.of().formatHex(seal.getCanonicalRequestChecksum().getDigest().toByteArray()),
                identity.offset(), identity.bytes());
    }

    /** Binds the task identity and every original catalog/row/provider/range field without embedding secrets. */
    public static Checksum checksum(TaskAdmissionSealRequest draft, Identity selected) {
        var deployment = selected.deployment();
        var table = selected.table();
        var snapshot = selected.snapshot();
        var revision = selected.revision();
        var membership = List.of("pangrova.retained-stage-file-window.v1",
                deployment.catalog(), deployment.incarnation(), deployment.revision(), table.tenant(),
                table.table().schema(), table.table().table(), snapshot.version(), snapshot.membershipId(),
                snapshot.manifestSha256(), snapshot.schemaSha256(), selected.field(), selected.filePublication(),
                selected.locatorSha256(), selected.contentSha256(), revision.provider().name(), revision.scopeSha256(),
                revision.objectKey(), revision.versionId(), revision.sizeBytes(), selected.offset(), selected.bytes());
        var digest = Sha256Digests.sha256();
        // An ordered JSON array fixes type and field boundaries; no iteration order is taken from a map.
        digest.update(CanonicalJsonMapper.writeValueAsStringUnchecked(membership).getBytes(StandardCharsets.UTF_8));
        digest.update(draft.toBuilder().clearCanonicalRequestChecksum().build().toByteArray());
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest.digest())).build();
    }

    @Override public String toString() { return "RetainedStageFileAdmission[identity=REDACTED]"; }
}
