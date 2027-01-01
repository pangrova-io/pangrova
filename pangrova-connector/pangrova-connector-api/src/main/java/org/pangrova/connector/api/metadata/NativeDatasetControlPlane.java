package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;

import org.pangrova.connector.api.commit.DistributedWriteCommitContext;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;

import java.util.List;
import java.util.OptionalLong;
import java.util.Optional;

/**
 * Metadata-only control of a Native dataset through authenticated Worker execution.
 * Implementations must not load JNI in the coordinator or transfer data rows.
 */
@Experimental
public interface NativeDatasetControlPlane {
    /**
     * Returns the Native storage schema's SHA-256 for these exact ordered columns.
     * A logical/JSON schema hash is not a substitute for the physical storage schema.
     */
    byte[] schemaFingerprint(ConnectorSession session, List<ConnectorTableMetadata.Column> columns);

    /** Native metadata registration is available only from the qualified original host. */
    default Optional<ExternalSourceRegistrationService> externalSourceRegistration(ConnectorSession session) {
        return Optional.empty();
    }

    /** The formal original event CREATE and independent SDK initialization must both be installed. */
    default boolean supportsRealtimeEventTableCreate() {
        return false;
    }

    /** Initializes an original accepted empty event store through its existing source publication owner. */
    default SourceSnapshot initializeRealtimeEventTable(ConnectorSession session,
            SourceRealtimeEventInitializationIntent intent, byte[] originalAuthorizationScope) {
        throw new UnsupportedOperationException("Realtime event initialization is not qualified");
    }

    /** Version-zero managed Blob first write requires its actual signed source and Worker cohort. */
    default boolean supportsOriginalBlobExtentCreate(ConnectorSession session, OriginalBlobCreateScope scope) {
        return false;
    }

    /** Typed accepted Blob APPEND is qualified only by its actual original Native owner and Worker cohort. */
    default boolean supportsOriginalBlobExtentAppend(ConnectorSession session, AcceptedSourceSnapshot accepted) {
        return false;
    }

    /** Original versioned OSS replacement is independent of existing ordinary INSERT capability. */
    default boolean supportsOriginalOrdinaryOssOverwrite(ConnectorSession session, AcceptedSourceSnapshot accepted) {
        return false;
    }

    /** An exact positive OSS parent requires independent authority for the specific row operation. */
    default boolean supportsOriginalOssStableMutation(ConnectorSession session, AcceptedSourceSnapshot accepted,
            org.pangrova.connector.api.enums.NativeWriteOperation operation) {
        return false;
    }

    /** Reopen the current target only under a live, independently admitted OSS mutation and read cohort. */
    default Optional<SourceSnapshot> originalOssStableMutationTarget(ConnectorSession session, SourceTableKey key) {
        return Optional.empty();
    }

    /** Current observed OSS BTree, visible only to the independently qualified scalar reader. */
    default Optional<SourceSnapshot> observedOssScalarRead(ConnectorSession session, SourceTableKey key) {
        return Optional.empty();
    }

    default Optional<SourceSnapshot> originalOssScalarIndexTarget(ConnectorSession session, SourceTableKey key) {
        return Optional.empty();
    }

    /** Independently reopens an already admitted event table and observes its actual official SDK identity. */
    default void verifyRealtimeEventTable(ConnectorSession session, AcceptedSourceSnapshot accepted,
            byte[] originalAuthorizationScope) {
        throw new UnsupportedOperationException("Realtime event initialization verification is not qualified");
    }

    /**
     * Returns the exact explicitly chosen format-owned physical schema. Ordinary
     * callers retain the established standard fingerprint path.
     */
    default byte[] schemaFingerprint(ConnectorSession session, List<ConnectorTableMetadata.Column> columns,
            NativeDatasetSchemaProfile profile) {
        if (profile != NativeDatasetSchemaProfile.STANDARD) {
            throw new UnsupportedOperationException("Native dataset schema profile is not qualified");
        }
        return schemaFingerprint(session, columns);
    }

    /** Read the exact stored field IDs under the current schema mutation owner. */
    default NativeDatasetOriginalSchema schemaEvolutionFields(ConnectorSession session,
            AcceptedSourceSnapshot snapshot, SplitPlanningBudget budget, java.util.Set<String> columns) {
        throw new UnsupportedOperationException("Published schema discovery is unavailable");
    }

    /** Publish SQL ALTER with the original read columns and the host's current ALTER authority. */
    default SourceSnapshot publishSchemaAlter(ConnectorSession session, SourceSchemaEvolutionIntent intent,
            java.util.Set<String> originalColumns) {
        throw new UnsupportedOperationException("Published schema alteration is unavailable");
    }

    /** Qualified original retained manifest field identities for generated values only. */
    default java.util.Optional<List<NativeDatasetOriginalField>> generatedValueSourceFields(
            ConnectorSession session, AcceptedSourceSnapshot snapshot, SplitPlanningBudget budget) {
        return java.util.Optional.empty();
    }

    /**
     * Private schema-only observation of the same Native input used by the physical fingerprint.
     * The caller must retain its exact table declaration. This grants no managed-media write.
     */
    default NativeDatasetInputSchema inputSchema(ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns) {
        throw new UnsupportedOperationException("Native input schema observation is not available");
    }

    /** Observe the same exact input and physical fence under an admitted ordinary schema profile. */
    default NativeDatasetInputSchema inputSchema(ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns, NativeDatasetSchemaProfile profile) {
        if (profile != NativeDatasetSchemaProfile.STANDARD) {
            throw new UnsupportedOperationException("Native input schema profile is not qualified");
        }
        return inputSchema(session, columns);
    }

    /** Private explicit format metadata observation. The physical fence belongs to the
     * target manifest shape, while the returned logical schema is the producer input. */
    default NativeDatasetInputSchema managedBlobInputSchema(ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns, List<String> declaredColumns) {
        throw new UnsupportedOperationException("Managed Blob input schema observation is unavailable");
    }

    /** Enumerates bounded physical partitions from one immutable dataset manifest, without rows.
     *  Every page shares the caller's original stage deadline and encoded metadata grant.
     */
    NativeDatasetScanPage scanPartitions(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget);

    /** Scan only a named, authorized source and its exact immutable manifest. */
    default NativeDatasetScanPage scanOrdinaryPartitions(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget) {
        throw new UnsupportedOperationException("No authorized ordinary source partition reader");
    }

    /** Exact typed ordinary Query partition metadata; never fall back to the older flattened closure. */
    default NativeDatasetScanPage scanOriginalExtentPartitions(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget) {
        throw new UnsupportedOperationException("Original typed extent partition scan is unavailable");
    }

    /** Non-secret immutable Worker observation only. Never an execution credential. */
    record RetainedReadWorker(String workerId, String admissionDomainId, String incarnationId,
            String inventorySha256) {
        public RetainedReadWorker {
            if (workerId == null || workerId.isBlank() || admissionDomainId == null || admissionDomainId.isBlank()
                    || incarnationId == null || incarnationId.isBlank()
                    || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(inventorySha256)) {
                throw new IllegalArgumentException("Retained partition cursor requires its exact Worker identity");
            }
        }
    }

    /** Continues the exact retained source on the same read Worker, not a general source scan. */
    interface RetainedPartitionCursor {
        RetainedReadWorker worker();

        /** Joining two independently accepted roles must not start a second physical read. */
        default void requireWorker(RetainedReadWorker expected) {
            if (!java.util.Objects.requireNonNull(expected).equals(worker())) {
                throw new IllegalStateException("Retained cursor differs from the independently admitted Worker");
            }
        }

        NativeDatasetScanPage page(OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget);
    }

    /** Observes the signed current Worker before a hold exists, without a lease, object IO, or an RPC. */
    default Optional<RetainedReadWorker> retainedPartitionDeclarationWorker(
            ConnectorSession session, AcceptedSourceSnapshot snapshot) {
        return Optional.empty();
    }

    /** Independently signed typed source admission under the existing Dataset lifecycle owner. */
    default Optional<SourceSnapshot> pinRetainedExtentDatasetSnapshot(ConnectorSession session,
            SourceTableKey key, long version, org.pangrova.connector.api.metadata.table.TableIdentity expected,
            org.pangrova.connector.api.index.SnapshotPinOwner owner, Optional<SourceRetentionIdentity> declared,
            Optional<RetainedReadWorker> worker) {
        throw new UnsupportedOperationException("Original typed Dataset retention is not qualified");
    }

    /** Observe only the original signed typed extent Worker; no pin or provider grant. */
    default Optional<RetainedReadWorker> retainedExtentDeclarationWorker(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        return retainedExtentDeclarationWorker(session, key, snapshot, identity, Optional.empty());
    }

    default Optional<RetainedReadWorker> retainedExtentDeclarationWorker(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot, org.pangrova.connector.api.metadata.table.TableIdentity identity,
            Optional<RetainedReadWorker> desired) {
        throw new UnsupportedOperationException("No original typed extent declaration Worker");
    }

    /** Optional private metadata lane for an already validated durable version hold. */
    default Optional<RetainedPartitionCursor> openRetainedPartitionCursor(ConnectorSession session,
            SourceTableKey table, org.pangrova.connector.api.index.SnapshotPinOwner owner,
            AcceptedSourceSnapshot snapshot) {
        return Optional.empty();
    }

    /** Retire retained media and scalar read holds after the query owner drains. */
    default void cleanupRetainedReads(
            org.pangrova.connector.api.query.ConnectorQueryAuthority authority) {
        // Other control roles have no retained read ownership.
    }

    /** Executes only an exact authoritative deletion batch and returns after actual SDK deletion joins. */
    void cleanupSourceObjects(ConnectorSession session, SourcePublicationReservation reservation);

    /** Prepares one immutable SDK manifest at the real PG reservation; UNKNOWN retains it for exact replay. */
    NativeWritePreparation prepareWrite(ConnectorSession session, ConnectorOutputTableHandle output,
            List<byte[]> fragments, DistributedWriteCommitContext context, SourcePublicationReservation reservation);

    /** Select once against the held original snapshot. Construct the format target only for a nonempty result. */
    default StableRowDelete.Completion deleteStableRows(ConnectorSession session, SourceSnapshot base,
            StableRowDelete predicate, org.pangrova.connector.api.commit.WriteAuthorizationReceipt authority,
            java.util.function.LongFunction<SourceTableState> targetForRemainingRows) {
        throw new UnsupportedOperationException("Stable-row DELETE requires the original Native mutation host");
    }

    /**
     * Private originally admitted IVF_FLAT L2 / BM25 publication; separate official qualification
     * is required and is not inferred from scalar or artifact availability.
     */
    default SourceSnapshot publishOfficialIndex(ConnectorSession session, SourceOfficialIndexIntent intent,
            byte[] originalAuthorizationScope) {
        throw new UnsupportedOperationException("Published official index is not qualified for this host");
    }

    /**
     * Private, already admitted exact scalar index operation. This port grants no public index DDL capability;
     * the host must retain the original producer and independent observation evidence before source adoption.
     */
    default SourceSnapshot publishScalarIndex(ConnectorSession session, SourceScalarIndexIntent intent,
            byte[] originalAuthorizationScope) {
        throw new UnsupportedOperationException("Published scalar index is not qualified for this host");
    }

}
