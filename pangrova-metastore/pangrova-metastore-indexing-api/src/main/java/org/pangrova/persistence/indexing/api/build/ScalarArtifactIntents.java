package org.pangrova.persistence.indexing.api.build;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import java.time.Instant;
import java.util.List;
import org.pangrova.common.api.annotation.Experimental;

/**
 * Durable pre-write tracking for scalar objects not yet transferred into file mappings.
 * New physical writes must fail closed when the configured backend lacks this authority.
 * The writer marks a successful synchronous close as drained even after its claim is lost.
 * An uncertain or unconfirmed write is never eligible for automatic deletion.
 */
@Experimental
public interface ScalarArtifactIntents {
    /** The authenticated catalog deployment that owns the attempt's object namespace. */
    record ObjectScope(String tenant, String catalog, String schema, String incarnation, long revision) {
        public ObjectScope {
            if (tenant == null || tenant.isBlank() || catalog == null || catalog.isBlank()
                    || schema == null || schema.isBlank() || incarnation == null || incarnation.isBlank()
                    || revision < 1) {
                throw new IllegalArgumentException("Expected a qualified scalar artifact deployment");
            }
        }
    }

    /** Immutable receipt from the single reserved PUT and the digest of the submitted bytes. */
    record ObjectReceipt(ExactObjectRevision object, String sha256) {
        public ObjectReceipt {
            if (object == null || object.sizeBytes() <= 0 || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid scalar artifact object receipt");
            }
        }
    }

    /** Reserve the unique provider submission against the existing WRITING attempt before any PUT. */
    default void claimScalarObject(ObjectScope scope, String path, ExactObjectRevision.Target target, String sha256) {
        throw new UnsupportedOperationException("Versioned scalar artifact ownership is required");
    }

    /** Retain the acknowledged version before stat, readback or mapping transfer. */
    default void recordScalarObject(ObjectScope scope, String path, ObjectReceipt receipt) {
        throw new UnsupportedOperationException("Versioned scalar artifact tracking is required");
    }

    /** Resolve the original receipt; external reclamation separately requires the durable handoff. */
    default ObjectReceipt requireScalarObject(ObjectScope scope, String path, boolean reclaim) {
        throw new UnsupportedOperationException("Versioned scalar artifact authority is required");
    }

    /** Reserve the exact original remote revision before issuing the externally visible delete. */
    default void reserveScalarObjectReclaim(ObjectScope scope, String path, ObjectReceipt receipt) {
        throw new UnsupportedOperationException("Versioned scalar reclamation authority is required");
    }

    default void beginScalarArtifactWrite(ScalarArtifactIntent intent) {
        throw new UnsupportedOperationException("Durable scalar artifact tracking is required");
    }

    default void markScalarArtifactDrained(ScalarArtifactIntent intent) {
        throw new UnsupportedOperationException("Durable scalar artifact tracking is required");
    }

    /** Bounded selection; candidates must be rechecked before external deletion. */
    default List<ScalarArtifactIntent> listReclaimableScalarArtifacts(Instant drainedBefore, int limit) {
        return List.of();
    }

    /** Selects a bounded fair batch and durably advances its scheduling priority before external work. */
    default List<ScalarArtifactIntent> pollScalarArtifactReclaimCandidates(Instant drainedBefore, int limit) {
        return listReclaimableScalarArtifacts(drainedBefore, limit);
    }

    /** Atomically fences mapping transfer and confirms no exact writer claim or mapping reference exists. */
    default boolean beginScalarArtifactReclaim(ScalarArtifactIntent intent) {
        throw new UnsupportedOperationException("Durable scalar artifact reclamation is required");
    }

    /** Retires the exact pending intent only after external deletion is confirmed. */
    default void completeScalarArtifactReclaim(ScalarArtifactIntent intent) {
        throw new UnsupportedOperationException("Durable scalar artifact reclamation is required");
    }

    /** True while any pre-mapping write or deletion still requires durable ownership. */
    default boolean hasScalarArtifactIntents(String indexId) {
        return false;
    }
}
