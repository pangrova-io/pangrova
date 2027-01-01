package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.enums.ConditionalBranchDropResult;
import org.pangrova.connector.api.enums.RetainedSnapshotUse;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;

/**
 * Snapshot-related metadata operations for a connector.
 *
 * <p>Extracted from {@link ConnectorMetadata} per Interface Segregation Principle.
 * Connectors that do not support snapshot-based time travel need not implement
 * these methods beyond the default empty stubs.</p>
 */
@Experimental
public interface ConnectorSnapshotMetadata {

    /**
     * Positive connector declaration for an already selected immutable read. The default is empty.
     * This is not snapshot ownership, a read fence, physical split qualification or dispatch authority.
     * Callers must independently validate the read selection and the durable hold.
     */
    default Set<RetainedSnapshotUse> retainedSnapshotUses(
            ConnectorSession session, ConnectorReadSelection selected) {
        return Set.of();
    }

    /**
     * Original accepted managed publication for an existing immutable read selection, when available.
     * A metadata observation only; the caller still owns the retained read, storage and execution authorities.
     */
    default Optional<AcceptedSourceSnapshot> retainedPublication(
            ConnectorSession session, ConnectorReadSelection selected) {
        return Optional.empty();
    }

    /** Bounded descriptor source for the already admitted named hold. No row execution capability. */
    record RetainedPartitionSource(AcceptedSourceSnapshot publication, ConnectorSplitSource splits,
            NativeDatasetControlPlane.RetainedReadWorker worker)
            implements AutoCloseable {
        public RetainedPartitionSource {
            java.util.Objects.requireNonNull(publication);
            java.util.Objects.requireNonNull(splits);
            java.util.Objects.requireNonNull(worker);
        }

        @Override public void close() { splits.close(); }
    }

    /** Catalog-only declaration for enrollment; this neither pins data nor authorizes a partition read. */
    record RetainedPartitionDeclaration(ConnectorReadSelection selection, AcceptedSourceSnapshot publication) {
        public RetainedPartitionDeclaration {
            java.util.Objects.requireNonNull(selection, "original catalog declaration");
            java.util.Objects.requireNonNull(publication, "original accepted publication");
        }
    }

    /** Private opt-in declaration before enrollment; a later durable hold still needs Native verification. */
    default Optional<RetainedPartitionDeclaration> retainedPartitionDeclaration(ConnectorSession session,
            ConnectorTableHandle table, SplitPlanningBudget budget) {
        return Optional.empty();
    }

    /** Readless preserved declaration and independently observed Native Worker, not a read or hold grant. */
    record RetainedPartitionEnrollment(RetainedPartitionDeclaration declaration,
            NativeDatasetControlPlane.RetainedReadWorker worker) {
        public RetainedPartitionEnrollment {
            java.util.Objects.requireNonNull(declaration);
            java.util.Objects.requireNonNull(worker);
        }
    }

    /** Absence of a currently qualified Worker cannot authorize a new Dataset definition. */
    default Optional<RetainedPartitionEnrollment> retainedPartitionEnrollment(ConnectorSession session,
            ConnectorTableHandle table, SplitPlanningBudget budget) {
        return Optional.empty();
    }

    /** Exact historical declaration observed through a private durable hold, not a new ordinary selection. */
    default Optional<ConnectorReadSelection> heldPartitionSelection(ConnectorSession session,
            ConnectorTableHandle table, org.pangrova.connector.api.index.SnapshotPinOwner owner,
            SplitPlanningBudget budget) {
        return Optional.empty();
    }

    /** Reuses the exact original owner and qualified Worker for every page of this immutable source. */
    default Optional<RetainedPartitionSource> openRetainedPartitionSource(ConnectorSession session,
            ConnectorReadSelection selected, org.pangrova.connector.api.index.SnapshotPinOwner owner,
            SplitPlanningBudget budget) {
        return Optional.empty();
    }

    /** The manifest is absent only while the original Dataset owner is confirming the first held stage. */
    record RetainedEventDataset(String tenant, String catalog, String schema, String name, long version,
                   Optional<String> manifestSha256) {
        public RetainedEventDataset {
            if (List.of(tenant, catalog, schema, name).stream().anyMatch(String::isBlank) || version <= 0) {
                throw new IllegalArgumentException("Invalid original event Dataset version");
            }
            manifestSha256.ifPresent(value -> {
                Sha256Digests.requireSha256(value, "event Dataset manifest");
                if (value.equals("0".repeat(64))) throw new IllegalArgumentException("Empty published manifest");
            });
        }
    }

    /** Fetch the exact initialized or merged base under the live query and original Dataset identity. */
    default Optional<RealtimeHistoryBase> retainedRealtimeHistoryBase(
            ConnectorSession session, SourceTableKey key, RetainedEventDataset dataset) {
        return Optional.empty();
    }

    /**
     * The metadata-only accepted base for an explicitly selected retained event history.
     * Its declaration is not a physical event scan or a proof of shard retention.
     */
    default Optional<RealtimeHistoryBase> retainedRealtimeHistoryBase(
            ConnectorSession session, ConnectorTableHandle table) {
        return Optional.empty();
    }

    /** Verifies the original Dataset query at the boundaries of a metadata-only compilation. */
    interface HistoryPin extends SelectedTableRead.QueryPin {
        void verify(org.pangrova.connector.api.query.ConnectorQueryAuthority owner,
                ConnectorReadSelection selection, SelectedTableRead evidence);
    }

    /**
     * Original immutable declaration and publication; event rows and physical work units remain unknown
     * until the separately retained history is frozen.
     *
     * @param selection original metadata-only immutable snapshot selection
     * @param publication original accepted base publication
     * @param admission present only for an exact, currently admitted Dataset history query
     */
    @Experimental
    record RealtimeHistoryBase(ConnectorReadSelection selection, AcceptedSourceSnapshot publication,
            Optional<SelectedTableRead> admission) {
        public RealtimeHistoryBase(ConnectorReadSelection selection, AcceptedSourceSnapshot publication) {
            this(selection, publication, Optional.empty());
        }

        public SelectedTableRead requireAdmission() {
            return admission.orElseThrow(() -> new SecurityException("Missing original Dataset history approval"));
        }

        public RealtimeHistoryBase {
            java.util.Objects.requireNonNull(selection, "selection");
            java.util.Objects.requireNonNull(publication, "publication");
            java.util.Objects.requireNonNull(admission).ifPresent(read -> {
                if (read.snapshot() != 2 || read.snapshot() != publication.version()
                        || !read.tenant().equals(publication.tenant())
                        || !read.deployment().equals(publication.deployment())
                        || !(read.queryPin().orElse(null) instanceof HistoryPin)
                        || selection.physicalOwner().isPresent()
                        || !selection.handle().tableIdentity().orElseThrow().equals(read.identity())) {
                    throw new SecurityException("History admission differs from its original declaration");
                }
            });
            if (selection.state() != org.pangrova.connector.api.enums.ReadSnapshotState.SNAPSHOT
                    || selection.snapshotId().orElseThrow() != publication.version()
                    || !selection.statistics().equals(org.pangrova.connector.api.metadata.table.TableStatistics.UNKNOWN)
                    || selection.statisticsVersion().isPresent()) {
                throw new IllegalArgumentException("Original history base is metadata-only, not event cardinality");
            }
        }
    }

    /** The catalog must still verify the original input, grants, exact outputs and head before publication. */
    @Experimental
    record RealtimeMergeTarget(SourceSnapshot source, SourceTableState target) {
        public RealtimeMergeTarget {
            java.util.Objects.requireNonNull(source, "source");
            java.util.Objects.requireNonNull(target, "target");
        }
    }

    /** Original admitted same-source held-media definition; this is metadata, not a public scan grant. */
    default Optional<OriginalRetainedMediaSelection> originalRetainedMediaSelection(
            ConnectorSession session, ConnectorTableHandle table) {
        return Optional.empty();
    }

    /** Select exact historical Blob metadata, independently of current-parent append admission. */
    default Optional<OriginalRetainedMediaSelection> originalRetainedBlobReadSelection(
            ConnectorSession session, ConnectorTableHandle table, long version) {
        return Optional.empty();
    }

    record OriginalRetainedMediaSelection(ConnectorReadSelection selection, AcceptedSourceSnapshot snapshot) {
        public OriginalRetainedMediaSelection {
            java.util.Objects.requireNonNull(selection);
            java.util.Objects.requireNonNull(snapshot);
            if (selection.snapshotId().orElseThrow() != snapshot.version()) {
                throw new IllegalArgumentException("Retained media differs from its original accepted publication");
            }
        }
    }

    /** Qualified metadata-only external source registration; default is not available. */
    default Optional<ExternalSourceRegistrationService> externalSourceRegistration(ConnectorSession session) {
        return Optional.empty();
    }

    /** Independent retained generation output contract, absent for unqualified connectors. */
    default Optional<RetainedGenerationOutput> generationOutputRetention(ConnectorSession session) {
        return Optional.empty();
    }

    /**
     * Declares the positional argument semantics of governed snapshot expiration
     * for this table. An empty result means that the connector has not qualified
     * the operation under a retention policy.
     *
     * <p>The result does not authorize expiration; the coordinator still applies
     * the table's retention policy, ownership and maintenance lease.</p>
     */
    default Optional<SnapshotExpirationArgumentPolicy> snapshotExpirationArgumentPolicy(
            ConnectorSession session, ConnectorTableHandle table) {
        return Optional.empty();
    }

    /**
     * Lists named references from catalog metadata for control-plane maintenance.
     * This is not a system-table row scan. Connectors without this capability
     * must fail explicitly so maintenance cannot silently skip supported tables.
     */
    default List<SnapshotReference> listSnapshotReferences(
            ConnectorSession session, ConnectorTableHandle table) {
        throw new UnsupportedOperationException("listSnapshotReferences not supported");
    }

    /**
     * Removes a non-main branch only if it still points to the observed snapshot.
     * A conflict or unknown commit state must not trigger an automatic replay;
     * maintenance must re-evaluate fresh catalog metadata on a later cycle.
     */
    default ConditionalBranchDropResult dropBranchIfSnapshotMatches(
            ConnectorSession session, ConnectorTableHandle table,
            String branchName, long expectedSnapshotId) {
        throw new UnsupportedOperationException("dropBranchIfSnapshotMatches not supported");
    }

    /**
     * Resolves the commit timestamp of a specific snapshot by its ID.
     *
     * <p>Used by the coordinator to rewrite version-based time travel queries
     * into timestamp-based time travel. Returns empty for connectors that
     * do not support snapshot-based time travel — this is the permanent
     * contract behavior, not a placeholder.</p>
     *
     * @param session    the current session context
     * @param schemaName the schema containing the table
     * @param tableName  the table name
     * @param snapshotId the snapshot ID to resolve
     * @return the commit timestamp of the snapshot, or empty if not supported
     */
    default Optional<Instant> resolveSnapshotTimestamp(
            ConnectorSession session, String schemaName, String tableName, long snapshotId) {
        return Optional.empty();
    }
}
