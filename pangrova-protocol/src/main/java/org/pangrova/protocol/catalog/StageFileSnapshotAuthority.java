package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.util.Objects;
import java.util.UUID;

/** Metadata-only selection for an already authorized, held Stage FILE row. Never issues a read grant. */
@Internal
public interface StageFileSnapshotAuthority {
    record Selection(SourceTableKey key, AcceptedSourceSnapshot snapshot, ExecutionAnchor owner,
            String field, UUID publicationId, String locatorSha256, String contentSha256, long bytes,
            String mimeType) {
        private static final int MAX_MIME_CHARS = 255;

        public Selection {
            Objects.requireNonNull(key);
            Objects.requireNonNull(snapshot);
            Objects.requireNonNull(owner);
            Objects.requireNonNull(publicationId);
            Sha256Digests.requireSha256(locatorSha256, "original Stage FILE locator SHA-256");
            Sha256Digests.requireSha256(contentSha256, "original Stage FILE content SHA-256");
            if (!key.tenant().equals(snapshot.tenant()) || field == null || field.isBlank() || field.length() > 1024
                    || bytes < 0 || mimeType == null
                    || mimeType.isBlank() || mimeType.length() > MAX_MIME_CHARS) {
                throw new IllegalArgumentException("Invalid retained Stage FILE selection");
            }
        }

        public SnapshotPinOwner pin() {
            return new SnapshotPinOwner("stage-file-read:" + owner.executionId(), 0, snapshot.membershipId());
        }
    }

    /** A logical SQL selection has no storage coordinates. Resolve it only under the original write grant. */
    record Publication(SourceTableKey key, AcceptedSourceSnapshot snapshot, ExecutionAnchor owner,
            String field, UUID publicationId, CatalogExecutionBinding catalog, String destination) {
        public Publication {
            Objects.requireNonNull(catalog);
            Objects.requireNonNull(destination);
            Objects.requireNonNull(owner);
            Objects.requireNonNull(publicationId);
            if (!key.tenant().equals(snapshot.tenant()) || field == null || field.isBlank()
                    || field.length() > 1024 || !snapshot.datasetUri().startsWith("s3://")) {
                throw new IllegalArgumentException("Invalid original managed FILE publication");
            }
        }

        public SnapshotPinOwner pin() {
            return new SnapshotPinOwner("stage-file-read:" + owner.executionId(), 0, snapshot.membershipId());
        }

        /** Bind only the row requested under this execution's original catalog and field selection. */
        public OriginalRetainedFile freeze(Selection row, ExactObjectRevision revision, String locator) {
            if (!key.equals(row.key()) || !snapshot.equals(row.snapshot()) || !owner.equals(row.owner())
                    || !field.equals(row.field()) || !publicationId.equals(row.publicationId())) {
                throw new IllegalArgumentException("Retained FILE row differs from the selected publication");
            }
            return OriginalRetainedFile.freeze(row, catalog, revision, locator, destination);
        }
    }

    /** Join the selected Stage publication and its exact row under the same transaction as its positive pin. */
    OriginalRetainedFile pinRetainedStageFile(Publication publication);

    /** Retains only the selected snapshot for this original execution and resolves its positive FILE root. */
    ExactObjectRevision pinRetainedStageFile(Selection selection);

    /** Returns the original positive Stage root, not a route supplied by the caller or a current-object lookup. */
    ExactObjectRevision requireRetainedStageFile(Selection selection);
}
