package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.enums.LogicalRowIdOperation;
import java.util.OptionalLong;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.util.List;
import java.util.Optional;

/** Catalog-owner authority for immutable source manifests, sharing the execution and write journal transaction. */
@Experimental
public interface ManagedSourceCatalog {

    /** Serving deployments must resolve names against the admitted query and current ACL. */
    interface SelectedNames extends ManagedSourceCatalog {
        List<String> selectedSchemaNames(org.pangrova.connector.api.session.ConnectorSession session);
        List<SchemaTableName> selectedTables(org.pangrova.connector.api.session.ConnectorSession session,
                Optional<String> exactSchemaName);
    }

    /**
     * Same original source owner, qualified from its selected signed catalog
     * declaration. A selected internal connector never calls naked tenant
     * lookups below, or creates an alternate JDBC catalog. Explicit absence
     * is a current authoritative result; failed authorization/unknown must throw.
     */
    interface SelectedNative extends SelectedNames {
        SourceCatalogDeclaration selectedDeclaration();
        Optional<RetainedIcebergSnapshot> selectedIcebergSnapshot(
                org.pangrova.connector.api.session.ConnectorSession session, SourceTableKey key,
                OptionalLong version);
        Optional<IcebergInitialWriteSeed> selectedIcebergInitialSeed(
                org.pangrova.connector.api.session.ConnectorSession session, SourceTableKey key, boolean retained);
        Optional<java.util.Map<String, String>> selectedSchemaProperties(
                org.pangrova.connector.api.session.ConnectorSession session, String exactSchemaName);

        // This role cannot be used through an unqualified key-only legacy call.
        @Override default Optional<RetainedIcebergSnapshot> retainedIcebergSnapshot(
                SourceTableKey key, OptionalLong version) {
            throw new SecurityException("Selected native snapshot requires the actual query session");
        }
        @Override default Optional<IcebergInitialWriteSeed> initialIcebergWriteSeed(SourceTableKey key) {
            throw new SecurityException("Selected native seed requires the actual query session");
        }
        @Override default Optional<IcebergInitialWriteSeed> retainedIcebergInitialSeed(SourceTableKey key) {
            throw new SecurityException("Selected native retained seed requires the actual query session");
        }
    }

    SourceCatalogDeployment deployment();

    /** Independent original equality-read placement is disabled unless installed by the catalog owner. */
    default boolean supportsRetainedIcebergEquality(RetainedIcebergSnapshot snapshot) {
        return false;
    }

    /** Mixed exact v2 deletes require their own independently installed release evidence. */
    default boolean supportsRetainedIcebergMixed(RetainedIcebergSnapshot snapshot) {
        return false;
    }

    /**
     * Resolves the active managed table and original JDBC metadata pointer, optionally selecting an
     * earlier committed snapshot of that same physical table. Empty denotes a table without an
     * enrolled Iceberg publication. A missing snapshot of an enrolled table is an error.
     */
    default Optional<RetainedIcebergSnapshot> retainedIcebergSnapshot(SourceTableKey key,
            OptionalLong snapshot) {
        return Optional.empty();
    }

    /** The current original empty CREATE seed, only for selecting its first qualified ordinary INSERT. */
    default Optional<IcebergInitialWriteSeed> initialIcebergWriteSeed(SourceTableKey key) {
        return Optional.empty();
    }

    /** Recheck a previously captured empty read against its original durable CREATE ownership. */
    Optional<IcebergInitialWriteSeed> retainedIcebergInitialSeed(SourceTableKey key);

    /** Bind an existing scalar build attempt to its accepted Iceberg publication. */
    default void pinIcebergScalarOwner(SourceTableKey key, RetainedIcebergSnapshot.Identity publication,
            org.pangrova.connector.api.index.SnapshotPinOwner owner,
            org.pangrova.connector.api.metadata.table.PhysicalSourceOwner physical) {
        throw new UnsupportedOperationException("Iceberg scalar source retention is unsupported");
    }

    /** Confirm that the existing release claim names exactly this accepted scalar source. */
    default void verifyIcebergScalarRelease(SourceTableKey key, RetainedIcebergSnapshot.Identity publication,
            org.pangrova.connector.api.index.SnapshotPinOwner owner,
            org.pangrova.connector.api.metadata.table.PhysicalSourceOwner physical) {
        throw new UnsupportedOperationException("Iceberg scalar source release is unsupported");
    }

    /** Enumerate physical holds for the authenticated table, optionally restricted to one index. */
    default List<org.pangrova.connector.api.index.SnapshotPinReference> icebergScalarPins(
            SourceTableKey key, Optional<String> index) {
        throw new UnsupportedOperationException("Iceberg scalar source retention is unsupported");
    }

    /** Records an exact Dataset owner without mutating SDK metadata or granting object deletion. */
    default void pinIcebergRetainedOwner(SourceTableKey key, RetainedIcebergSnapshot.Identity publication,
            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Iceberg accepted-publication holds are unsupported");
    }

    /** Checks both the immutable accepted membership and the original active owner. */
    default void validateIcebergRetainedOwner(SourceTableKey key, RetainedIcebergSnapshot.Identity publication,
            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Iceberg accepted-publication holds are unsupported");
    }

    /**
     * Retires the exact original publication owner without consulting a mutable head.
     * Empty means no accepted publication of this original table; false means release is unproved.
     * Only an acquired recorded owner can prove retirement; an unrecorded uncertain attempt may be tombstoned
     * without proving that a historic ordinary SDK tag was absent.
     */
    default Optional<Boolean> retireIcebergRetainedOwner(SourceTableKey key, long snapshot,
            org.pangrova.connector.api.metadata.table.TableIdentity table,
            org.pangrova.connector.api.index.SnapshotPinOwner owner, boolean uncertain) {
        return Optional.empty();
    }

    /**
     * Connector-internal, table-scoped capability classification. It neither selects a tenant's
     * data nor grants publication or mutation authority.
     */
    default boolean hasReceiptBackedIcebergPublication(SchemaTableName table) {
        throw new UnsupportedOperationException("Catalog cannot classify an Iceberg table publication");
    }

    /** Serializes an already-authorized ordinary SDK metadata mutation with receipt-backed enrollment. */
    default <T> T runOrdinaryIcebergMutation(SchemaTableName table, java.util.function.Supplier<T> mutation) {
        throw new UnsupportedOperationException("Catalog cannot fence an ordinary Iceberg mutation");
    }

    /** Serializes an SDK rewrite with the first receipt-backed publication of this physical table. */
    default <T> T runIcebergRewrite(SourceTableKey key, java.util.function.Supplier<T> rewrite) {
        return runIcebergRewrite(key, rewrite, snapshot -> {
            throw new UnsupportedOperationException(
                    "Iceberg rewrite requires receipt-backed publication for an accepted table");
        });
    }

    /** Runs the enrolled branch with its original snapshot while the catalog pointer remains locked. */
    default <T> T runIcebergRewrite(SourceTableKey key, java.util.function.Supplier<T> rewrite,
            java.util.function.Function<RetainedIcebergSnapshot, T> enrolled) {
        throw new UnsupportedOperationException("Catalog cannot authorize an Iceberg SDK rewrite");
    }

    /** Verifies an admitted maintenance run at the selected enrolled Iceberg pointer. */
    default <T> T runControlledIcebergCompaction(SourceTableKey key, String principal, ConnectorMaintenanceRun run,
            java.util.function.Supplier<T> rewrite, java.util.function.Function<RetainedIcebergSnapshot, T> enrolled) {
        throw new UnsupportedOperationException("Catalog cannot validate an Iceberg compaction lease");
    }

    /** Largest row count one listing page may return; a larger request is rejected, never truncated. */
    int MAX_LISTING_PAGE = 1024;

    void createSchema(String tenant, String schema);

    /** Atomically creates the exact namespace, returning false if it already exists. */
    default boolean createSchemaIfAbsent(String tenant, String schema) {
        throw new UnsupportedOperationException("Atomic source schema creation is unsupported");
    }

    /**
     * Removes only the exact empty namespace, with typed absent/not-empty outcomes.
     * Accepted historical publications are independent; this never grants object deletion.
     */
    default void dropSchema(String tenant, String schema) {
        throw new UnsupportedOperationException("Managed source schema removal is unsupported");
    }

    /**
     * Reads one bounded page of schema names strictly after {@code afterSchema} in the authority's own
     * stable schema order. An empty cursor starts at the first name; the authority never stores a blank
     * name, so the empty cursor cannot skip a row.
     */
    List<String> listSchemas(String tenant, String afterSchema, int limit);

    /** Proves one schema's existence without reading its siblings. */
    boolean schemaExists(String tenant, String schema);

    /**
     * Reads one bounded page of table heads strictly after {@code after} in the authority's stable
     * (schema, table) order, optionally restricted to one schema. An empty cursor starts at the first head.
     */
    List<SchemaTableName> listTables(String tenant, Optional<String> schema, SchemaTableName after, int limit);

    /** Rejects an unbounded or non-positive listing page request. */
    static int requireListingPage(int limit) {
        if (limit <= 0 || limit > MAX_LISTING_PAGE) {
            throw new IllegalArgumentException("Listing page bound must be within 1.." + MAX_LISTING_PAGE);
        }
        return limit;
    }

    void create(SourceTableState table);
    Optional<SourceTableState> load(SourceTableKey key);
    void drop(SourceTableState expected);
    SourceSnapshot snapshot(SourceTableState selector);

    /** Atomically replaces an empty, never-published table definition under its exact expected head. */
    default void replaceUnpublishedDefinition(SourceTableState expected, SourceTableState next) {
        throw new UnsupportedOperationException("Unpublished source schema evolution is unsupported");
    }

    /** Retains an exact requested schema transition; neither prepares nor publishes a physical manifest. */
    default void recordSchemaEvolutionIntent(SourceSchemaEvolutionIntent intent) {
        throw new UnsupportedOperationException("Managed source schema evolution intent is unsupported");
    }

    /**
     * Reopens the original requested schema transition for the current execution and exact still-current base.
     * This is immutable proposal metadata, not a preparation receipt or publication authority.
     */
    default Optional<SourceSchemaEvolutionIntent> reopenSchemaEvolutionIntent(String executionId, SourceSnapshot base) {
        throw new UnsupportedOperationException("Managed source schema evolution intent recovery is unsupported");
    }

    /** Metadata only; the connector must supply actual exact-version Native observation before calling. */
    default void registerExternal(ExternalSourceRegistration registration) {
        throw new UnsupportedOperationException("External source registration is unsupported");
    }

    default Optional<ExternalSourceRegistration> loadExternal(SourceTableKey key) {
        throw new UnsupportedOperationException("External source registration is unsupported");
    }

    /** Unregisters the exact external descriptor, never deleting source objects. */
    default void unregisterExternal(ExternalSourceRegistration expected) {
        throw new UnsupportedOperationException("External source registration is unsupported");
    }

    /** Reopen only the active immutable generation owner from the existing accepted publication ledger. */
    default Optional<SourceSnapshot> retainedGenerationOutput(SourceTableKey key,
            RetainedGenerationOutput.Receipt receipt) {
        throw new UnsupportedOperationException("Original retained generation lookup is unsupported");
    }

    /** Exact V168 retirement evidence, available only while the original name has no live head. */
    default Optional<GenerationOutputRetirement> generationOutputRetirement(SourceTableKey key,
            RetainedGenerationOutput.Receipt receipt) {
        return Optional.empty();
    }

    /** Original accepted publication and the release status of its exact durable owner. */
    record GenerationOutputRetirement(SourceSnapshot snapshot, boolean released) {
        public GenerationOutputRetirement {
            java.util.Objects.requireNonNull(snapshot);
        }
    }

    /** Holds a positive accepted publication, independently of the lifetime of its SQL head. */
    default SourceSnapshot pinRetainedSnapshot(SourceTableKey key, long version,
            org.pangrova.connector.api.metadata.table.TableIdentity identity,
            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Managed source durable holds are unsupported");
    }

    default SourceSnapshot validateRetainedSnapshot(SourceTableKey key, long version,
            org.pangrova.connector.api.metadata.table.TableIdentity identity,
            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Managed source durable holds are unsupported");
    }

    default void unpinRetainedSnapshot(SourceTableKey key, long version,
            org.pangrova.connector.api.metadata.table.TableIdentity identity,
            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Managed source durable holds are unsupported");
    }

    /** Holds the exact immutable accepted membership, not a lookup by a mutable table incarnation/name. */
    default SourceSnapshot pinRetainedSnapshot(SourceTableKey key, SourceRetentionIdentity identity,
            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Exact accepted-publication holds are unsupported");
    }

    default SourceSnapshot validateRetainedSnapshot(SourceTableKey key, SourceRetentionIdentity identity,
            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Exact accepted-publication holds are unsupported");
    }

    /** Terminally releases only the selected historical accepted membership, even after a same-name replacement. */
    default void unpinRetainedSnapshot(SourceTableKey key, SourceRetentionIdentity identity,
            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Exact accepted-publication holds are unsupported");
    }

    /** Returns the exact current accepted identity only for a qualified, already activated epoch. */
    default Optional<org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity>
            retainedLogicalRowIdentity(SourceTableState base) {
        return Optional.empty();
    }

    /** Reserve IDs before dispatch; only an exact current execution owner may allocate them. */
    default LogicalRowIdRange reserveLogicalRowIds(SourceTableState base, String executionId,
            String logicalWriterId, int rangeSequence, LogicalRowIdOperation operation, long count) {
        throw new UnsupportedOperationException("Managed logical row identity is unsupported");
    }

    /** Durably allocates the sole candidate address before a Worker prepares any manifest. */
    SourcePublicationReservation reserve(SourceTableState base, List<byte[]> fragments,
            DistributedWriteCommitContext intent);

    /** Commits an exact issuance before the selected Worker may start an SDK preparation call. */
    SourcePrepareInvocation issuePreparation(SourcePublicationReservation reservation, int pageIndex,
            String afterPath, String workerEndpoint, byte[] requestSha256);

    /** Records the matching actual SDK join response; RPC expiry or writer completion cannot call this. */
    void acknowledgePreparation(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
            byte[] responseSha256);

    /** Registers a real SDK new-object page under the same fenced candidate, retaining it on UNKNOWN. */
    void registerObjects(SourcePublicationReservation reservation, PreparedSourcePublication publication,
            SourceObjectPage page);

    /** Registers a page only from its exact previously joined SDK response and original issuance. */
    default void registerJoinedObjects(SourcePublicationReservation reservation, PreparedSourcePublication publication,
            SourceObjectPage page, SourcePrepareInvocation invocation, byte[] joinedResponse) {
        throw new UnsupportedOperationException("Exact joined source registration is unsupported");
    }

    /** Atomically accepts the prepared manifest, advances the head and commits the exact redo journal. */
    SourceSnapshot accept(SourcePublicationReservation reservation, PreparedSourcePublication publication,
            SourceTableState next);

    /** Reconciles exact durable write truth under current owner, original deployment and current write authority. */
    Optional<SourceSnapshot> accepted(SourceTableState base, List<byte[]> fragments,
            DistributedWriteCommitContext intent);

    /** Marks a bounded deletion set only after all issued SDK calls have durably joined and references are excluded. */
    Optional<SourceCleanupBatch> reserveCleanup(SourcePublicationReservation reservation);

    /** Acknowledges actual joined idempotent storage deletion of the exact reserved batch. */
    void completeCleanup(SourcePublicationReservation reservation, SourceCleanupBatch batch);

    /** Requires joined exact provider observations in addition to the original typed retirement grant. */
    default void completeExactCleanup(SourcePublicationReservation reservation, SourceCleanupBatch batch,
            SourceCleanupAbsenceProof proof) {
        throw new UnsupportedOperationException("Exact source absence acknowledgement is unavailable");
    }

    /** Establishes an exact unpublished barrier; retained objects remain held until producer drain is proved. */
    DistributedWriteAbortReceipt abort(SourcePublicationReservation reservation);

}
