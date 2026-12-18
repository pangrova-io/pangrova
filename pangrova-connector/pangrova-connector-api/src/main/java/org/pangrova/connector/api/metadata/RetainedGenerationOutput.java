package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;

import java.util.Objects;
import java.util.Optional;

/** Exact connector-owned retention of a committed materialization generation, independent of query reader leases. */
@Experimental
public interface RetainedGenerationOutput {
    /** Original generation owner plus atomic producer receipt, never the mutable live head. */
    record Receipt(SchemaTableName table, long version, String fingerprint, String manifestSha256,
            SnapshotPinOwner owner) {
        public Receipt {
            Objects.requireNonNull(table);
            Objects.requireNonNull(owner).requireMaterializationGeneration();
            if (version <= 0 || !Sha256Digests.isSha256Hex(fingerprint) || !Sha256Digests.isSha256Hex(manifestSha256)) {
                throw new IllegalArgumentException("Generation output requires an exact atomic producer receipt");
            }
        }
    }

    /** Hold before the generation becomes publicly visible. All format verification must join. */
    void acquire(Receipt receipt);

    /** Opaque immutable source identity, without leaking any format metadata representation. */
    record Selection(long version, String readIdentity) {
        public Selection {
            if (version <= 0 || readIdentity == null || readIdentity.isBlank()) {
                throw new IllegalArgumentException("Invalid retained generation selection");
            }
        }
    }

    /** Only an existing held accepted publication may supply an exact output selector. */
    Optional<Selection> restore(Receipt receipt);

    /** The owning format validates the actual planner binding against its original retained proof. */
    void requireSelection(Receipt receipt, ConnectorReadSelection selected);

    /**
     * Complete an interrupted retirement only when the original owner proves the absent head and
     * the exact released hold. Connectors without an authoritative tombstone must decline.
     */
    default boolean finishRetirementWithoutHead(Receipt receipt) {
        return false;
    }

    /** Metadata-only release of the exact original hold, after durable no-reader retirement. */
    void release(Receipt receipt);
}
