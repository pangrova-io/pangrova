package org.pangrova.query.api.session;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Kernel-only Stage child write context. A permit still requires current durable V160/V165 proof at admission. */
@Internal
public record StageImportWritePermit(UUID importId, String childExecutionId, String manifestSha256,
        String rowManifestSha256, String sqlSha256, ExecutionAnchor parentAnchor,
        String tableId, String catalog, String schema, String table, String fileColumn,
        String physicalTableId, String catalogIncarnation, long catalogRevision, long baseVersion,
        Optional<FrozenNativeWriter> frozenNativeWriter) {
    public StageImportWritePermit(UUID importId, String childExecutionId, String manifestSha256,
            String rowManifestSha256, String sqlSha256, ExecutionAnchor parentAnchor,
            String tableId, String catalog, String schema, String table, String fileColumn,
            String physicalTableId, String catalogIncarnation, long catalogRevision, long baseVersion) {
        this(importId, childExecutionId, manifestSha256, rowManifestSha256, sqlSha256, parentAnchor, tableId,
                catalog, schema, table, fileColumn, physicalTableId, catalogIncarnation, catalogRevision,
                baseVersion, Optional.empty());
    }

    public StageImportWritePermit {
        Objects.requireNonNull(importId);
        Objects.requireNonNull(parentAnchor);
        Objects.requireNonNull(frozenNativeWriter);
        if (!("stage-import:" + importId).equals(parentAnchor.executionId())
                || !List.of(manifestSha256, rowManifestSha256, sqlSha256).stream().allMatch(
                        Sha256Digests::isSha256Hex) || catalogRevision <= 0 || baseVersion < 0
                || List.of(childExecutionId, tableId, catalog, schema, table, fileColumn, physicalTableId,
                        catalogIncarnation).stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("Incomplete Stage child write authority");
        }
    }

    /** An original Native target is an enrolled physical process, not any Worker with this logical name. */
    public record FrozenNativeWriter(String workerId, String admissionDomainId, String incarnationId,
                                     String inventorySha256) {
        public FrozenNativeWriter {
            if (workerId == null || workerId.isBlank() || !Sha256Digests.isSha256Hex(inventorySha256)) {
                throw new IllegalArgumentException("Incomplete frozen Stage write placement");
            }
            requireCanonicalUuid(admissionDomainId);
            requireCanonicalUuid(incarnationId);
        }

        private static void requireCanonicalUuid(String value) {
            if (value == null || !UUID.fromString(value).toString().equals(value)) {
                throw new IllegalArgumentException("Frozen Stage writer requires canonical Worker identities");
            }
        }
    }

}
