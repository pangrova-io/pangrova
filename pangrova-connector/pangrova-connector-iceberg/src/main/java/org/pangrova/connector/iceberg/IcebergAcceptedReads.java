package org.pangrova.connector.iceberg;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.enums.IcebergSystemTableKind;
import org.pangrova.connector.iceberg.handle.IcebergSystemTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** The catalog owns membership selection; each SDK operation owns and closes its exact FileIO. */
final class IcebergAcceptedReads {
    static final String MEMBERSHIP_PROPERTY = "pangrova.internal.iceberg-read-membership";
    static final IcebergAcceptedReads NONE = new IcebergAcceptedReads(Optional.empty(), null);
    private final Optional<ManagedSourceCatalog> authority;
    private final Supplier<ObjectStoreAccessorProvider> stores;

    IcebergAcceptedReads(Optional<ManagedSourceCatalog> authority, Supplier<ObjectStoreAccessorProvider> stores) {
        this.authority = authority;
        this.stores = stores;
    }

    boolean selectedInternal() {
        return authority.orElse(null) instanceof ManagedSourceCatalog.SelectedNative;
    }

    private ManagedSourceCatalog.SelectedNative selectedOwner() {
        if (authority.orElse(null) instanceof ManagedSourceCatalog.SelectedNative owner) return owner;
        throw new IllegalStateException("No selected internal Iceberg source owner");
    }

    static org.pangrova.connector.api.query.ConnectorQueryOperation enterSelectedRead(ConnectorSession session) {
        var query = session.getQueryAuthority().orElseThrow(
                () -> new SecurityException("Selected Iceberg read requires the actual admitted query"));
        if (query.isClosed() || query.queryId().isBlank()) {
            throw new SecurityException("Selected Iceberg query admission is closed");
        }
        return query.enterOperation();
    }

    private void requireSelectedDeclaration(SourceCatalogDeclaration actual) {
        var selected = selectedOwner().selectedDeclaration();
        if (!selected.equals(actual)) {
            throw new SecurityException("Selected Iceberg immutable result belongs to another catalog declaration");
        }
    }

    List<String> selectedSchemas(ConnectorSession session) {
        try (var operation = enterSelectedRead(session)) {
            return List.copyOf(selectedOwner().selectedSchemaNames(session));
        }
    }

    Optional<java.util.Map<String, String>> selectedSchemaProperties(ConnectorSession session, String schema) {
        try (var operation = enterSelectedRead(session)) {
            return selectedOwner().selectedSchemaProperties(session, schema).map(java.util.Map::copyOf);
        }
    }

    List<SchemaTableName> selectedTables(ConnectorSession session, Optional<String> schema) {
        try (var operation = enterSelectedRead(session)) {
            return List.copyOf(selectedOwner().selectedTables(session, schema));
        }
    }

    private Optional<org.pangrova.connector.api.metadata.IcebergInitialWriteSeed> selectInitial(
            ConnectorSession session, ManagedSourceCatalog owner, SourceTableKey key, boolean retained) {
        if (owner instanceof ManagedSourceCatalog.SelectedNative selected) {
            try (var operation = enterSelectedRead(session)) {
                var result = selected.selectedIcebergInitialSeed(session, key, retained);
                result.ifPresent(seed -> requireSelectedDeclaration(seed.catalog()));
                return result;
            }
        }
        return retained ? owner.retainedIcebergInitialSeed(key) : owner.initialIcebergWriteSeed(key);
    }

    Optional<RetainedIcebergSnapshot> lookup(ConnectorSession session, SchemaTableName name, OptionalLong version) {
        return authority.flatMap(owner -> {
            var key = sessionKey(session, owner, name);
            Optional<RetainedIcebergSnapshot> selected;
            if (owner instanceof ManagedSourceCatalog.SelectedNative internal) {
                try (var operation = enterSelectedRead(session)) {
                    selected = internal.selectedIcebergSnapshot(session, key, version);
                    selected.ifPresent(read -> requireSelectedDeclaration(read.catalog()));
                }
            } else {
                selected = owner.retainedIcebergSnapshot(key, version);
            }
            selected.ifPresent(read -> {
                if (!read.key().equals(key) || !read.catalog().deployment().equals(owner.deployment())
                        || (version.isPresent() && read.snapshot() != version.getAsLong())) {
                    throw new SecurityException("Iceberg membership differs from its authorized selection");
                }
            });
            return selected;
        });
    }

    Optional<org.pangrova.connector.api.metadata.IcebergInitialWriteSeed> initialWriteSeed(
            ConnectorSession session, SchemaTableName name) {
        return authority.flatMap(owner -> {
            var key = sessionKey(session, owner, name);
            var selected = selectInitial(session, owner, key, false);
            selected.ifPresent(seed -> {
                if (!seed.key().equals(key) || !seed.catalog().deployment().equals(owner.deployment())) {
                    throw new SecurityException("Iceberg initial seed differs from its authorized selection");
                }
            });
            return selected;
        });
    }

    Optional<org.pangrova.connector.api.metadata.IcebergInitialWriteSeed> initialWriteSeed(
            ConnectorSession session, IcebergTableHandle handle) {
        if (handle.snapshotId().isPresent()) return Optional.empty();
        var name = new SchemaTableName(handle.schemaName(), handle.tableName());
        var selected = authority.flatMap(owner -> {
            var key = sessionKey(session, owner, name);
            var retained = selectInitial(session, owner, key, true);
            retained.ifPresent(seed -> {
                if (!seed.key().equals(key) || !owner.deployment().equals(seed.catalog().deployment())) {
                    throw new SecurityException("Iceberg empty read belongs to a different deployment");
                }
            });
            return retained;
        });
        selected.ifPresent(seed -> {
            if (!seed.tableRoot().equals(handle.tableLocation())
                    || !seed.metadataUri().equals(handle.metadataFileLocation())) {
                throw new IllegalArgumentException("Original empty Iceberg handle differs from its committed seed");
            }
        });
        return selected;
    }

    IcebergTableHandle initialHandle(ConnectorSession session,
            org.pangrova.connector.api.metadata.IcebergInitialWriteSeed seed) {
        var name = seed.key().table();
        return withInitialTable(session, seed,
                table -> IcebergTableHandleFactory.fromTable(name.schema(), name.table(), table));
    }

    <T> T withInitialTable(ConnectorSession session,
            org.pangrova.connector.api.metadata.IcebergInitialWriteSeed seed,
            IcebergRetainedFileScan.TableRead<T> read) {
        if (selectedInternal()) {
            try (var operation = enterSelectedRead(session)) {
                requireSeedRetained(session, seed);
                return IcebergRetainedFileScan.withInitialTable(seed, stores, read);
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot read the selected original empty Iceberg seed", failure);
            }
        }
        try {
            return IcebergRetainedFileScan.withInitialTable(seed, stores, read);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot read the original empty Iceberg seed", failure);
        }
    }

    /** Uses the original SDK schema and exact publication, then asks the host to record or validate the owner. */
    boolean retainSnapshotOwner(ConnectorSession session, SchemaTableName name, long snapshot,
            TableIdentity expected, SnapshotPinOwner pin, boolean validate) {
        if (session == null || authority.isEmpty()) return false;
        pin.requireRetainedSourceOwner();
        var selected = lookup(session, name, OptionalLong.of(snapshot));
        if (selected.isEmpty()) return false;
        var publication = selected.orElseThrow();
        withTable(session, publication, table -> {
            var handle = IcebergTableHandleFactory.fromTable(name.schema(), name.table(), table)
                    .withSnapshotId(snapshot);
            var actual = IcebergReadSchema.fromAcceptedPublication(handle, table, table.operations().current(),
                    table.snapshot(snapshot)).tableIdentity();
            if (!expected.equals(actual)) {
                throw new IllegalStateException(
                        "Retained source schema differs from the original Iceberg publication");
            }
            return null;
        });
        var owner = authority.orElseThrow();
        if (validate) owner.validateIcebergRetainedOwner(publication.key(), publication.identity(), pin);
        else owner.pinIcebergRetainedOwner(publication.key(), publication.identity(), pin);
        return true;
    }

    Optional<Boolean> retireSnapshotOwner(ConnectorSession session, SchemaTableName name, long snapshot,
            TableIdentity table, SnapshotPinOwner pin, boolean uncertain) {
        if (session == null || authority.isEmpty()) return Optional.empty();
        pin.requireRetainedSourceOwner();
        var owner = authority.orElseThrow();
        return owner.retireIcebergRetainedOwner(sessionKey(session, owner, name), snapshot, table, pin, uncertain);
    }

    void scalarHold(ConnectorSession session, SchemaTableName name, long snapshot,
            SnapshotPinOwner pin, org.pangrova.connector.api.metadata.table.PhysicalSourceOwner physical,
            boolean release) {
        var selected = lookup(session, name, OptionalLong.of(snapshot)).orElseThrow();
        var owner = authority.orElseThrow();
        if (release) owner.verifyIcebergScalarRelease(selected.key(), selected.identity(), pin, physical);
        else owner.pinIcebergScalarOwner(selected.key(), selected.identity(), pin, physical);
    }

    java.util.List<org.pangrova.connector.api.index.SnapshotPinReference> scalarPins(ConnectorSession session,
            SchemaTableName name, Optional<String> index) {
        var owner = authority.orElseThrow();
        return owner.icebergScalarPins(sessionKey(session, owner, name), index);
    }

    IcebergRetainedFileScan.TableView openIndexTable(RetainedIcebergSnapshot selected) {
        try {
            return IcebergRetainedFileScan.openTable(selected, stores);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot open the original Iceberg scalar source", failure);
        }
    }

    boolean hasReceiptBackedPublication(SchemaTableName name) {
        return authority.map(owner -> owner.hasReceiptBackedIcebergPublication(name)).orElse(false);
    }

    void requireOrdinaryTable(SchemaTableName name) {
        if (hasReceiptBackedPublication(name)) {
            throw new UnsupportedOperationException(
                    "Iceberg lifecycle operation requires receipt-backed publication for an accepted table");
        }
    }

    <T> T runOrdinaryMutation(SchemaTableName name, Supplier<T> action) {
        if (authority.isEmpty()) return action.get();
        return authority.orElseThrow().runOrdinaryIcebergMutation(name, action);
    }

    void runOrdinaryMutation(SchemaTableName name, Runnable action) {
        runOrdinaryMutation(name, () -> {
            action.run();
            return null;
        });
    }

    /** Ordinary SDK metadata paths must not change an enrolled exact-version publication. */
    void requireOrdinaryMutation(ConnectorSession session, SchemaTableName table) {
        if (selectedInternal() || lookup(session, table, OptionalLong.empty()).isPresent()
                || initialWriteSeed(session, table).isPresent()) {
            throw new UnsupportedOperationException(
                    "Iceberg mutation requires receipt-backed publication for an accepted table");
        }
    }

    Optional<IcebergSystemTableHandle> metadata(ConnectorSession session, SchemaTableName table,
            IcebergSystemTableKind kind) {
        var selected = lookup(session, table, OptionalLong.empty());
        if (selected.isPresent()) {
            var parent = selected.orElseThrow();
            return Optional.of(new IcebergSystemTableHandle(retainedHandle(session, parent), kind,
                    parent.tableUuid().toString(), parent.metadataUri(),
                    parent.members().get(parent.metadataUri()).revision().sizeBytes(),
                    Optional.of(parent.membershipDigest())));
        }
        return initialWriteSeed(session, table).map(seed -> new IcebergSystemTableHandle(
                initialHandle(session, seed).asRetainedReadOnly(), kind, seed.tableUuid().toString(),
                seed.metadataUri(),
                seed.metadata().revision().sizeBytes(), Optional.of(seed.membershipDigest())));
    }

    record MetadataOwner(TableIdentity identity, SourceCatalogDeclaration catalog,
            RetainedIcebergSnapshot.Member metadata) {}

    /** Reopen the selected publication under the caller's authority, including a pre-append CREATE. */
    MetadataOwner requireMetadata(ConnectorSession session, IcebergSystemTableHandle system) {
        var base = system.baseTable();
        if (base.snapshotId().isEmpty()) {
            var seed = initialWriteSeed(session, base).orElseThrow(() ->
                    new SecurityException("Original empty Iceberg metadata is unavailable"));
            requireMetadataOwner(system, seed.tableUuid(), seed.tableRoot(), seed.metadataUri(),
                    seed.membershipDigest(), seed.metadata());
            return withInitialTable(session, seed, sdk -> new MetadataOwner(
                    IcebergReadBinder.liveIdentity(sdk.operations().current()), seed.catalog(), seed.metadata()));
        }
        var parent = lookup(session, base).orElseThrow(() ->
                new SecurityException("Selected Iceberg metadata is no longer retained"));
        var member = parent.members().get(parent.metadataUri());
        requireMetadataOwner(system, parent.tableUuid(), parent.tableRoot(), parent.metadataUri(),
                parent.membershipDigest(), member);
        return withTable(session, parent, sdk -> new MetadataOwner(
                IcebergReadBinder.liveIdentity(sdk.operations().current()), parent.catalog(), member));
    }

    private static void requireMetadataOwner(IcebergSystemTableHandle system, java.util.UUID uuid,
            String root, String uri, String membership, RetainedIcebergSnapshot.Member member) {
        var base = system.baseTable();
        if (!uuid.toString().equals(system.tableUuid()) || !root.equals(base.tableLocation())
                || !uri.equals(base.metadataFileLocation()) || !uri.equals(system.metadataLocation())
                || !membership.equals(system.acceptedMembership().orElseThrow())
                || member.revision().sizeBytes() != system.metadataLength()
                || member.revision().provider() != org.pangrova.common.enums.StorageType.S3) {
            throw new SecurityException("Iceberg metadata differs from the original accepted S3 object");
        }
    }

    void requireOrdinarySystemTable(ConnectorSession session, SchemaTableName table) {
        if (lookup(session, table, OptionalLong.empty()).isPresent() || initialWriteSeed(session, table).isPresent()) {
            throw new UnsupportedOperationException(
                    "Iceberg system metadata requires original manifest versions for receipt-backed tables");
        }
    }

    IcebergTableHandle retainedHandle(ConnectorSession session, RetainedIcebergSnapshot selected) {
        var name = selected.key().table();
        // FULL describes a current-table request. Preserve the accepted snapshot
        // explicitly so a later write can prove its exact base without reselecting.
        return withTable(session, selected, table -> IcebergTableHandleFactory.fromTable(
                name.schema(), name.table(), table, Optional.of(selected.snapshot())).asRetainedReadOnly());
    }

    <T> T runRewrite(ConnectorSession session, SchemaTableName name, ConnectorMaintenanceRun run, Supplier<T> rewrite,
            java.util.function.Function<RetainedIcebergSnapshot, T> enrolled) {
        if (authority.isEmpty()) return rewrite.get();
        var owner = authority.orElseThrow();
        var key = sessionKey(session, owner, name);
        return run == null ? owner.runIcebergRewrite(key, rewrite, enrolled)
                : owner.runControlledIcebergCompaction(key, session.getUser(), run, rewrite, enrolled);
    }

    private static SourceTableKey sessionKey(ConnectorSession session, ManagedSourceCatalog owner,
            SchemaTableName name) {
        if (!session.getCatalog().equals(Optional.of(owner.deployment().catalog())) || session.getUser() == null
                || session.getUser().isBlank()) throw new SecurityException("Iceberg needs a catalog session");
        return new SourceTableKey(session.getProperties().get("tenant_id"), name);
    }

    Optional<RetainedIcebergSnapshot> lookup(ConnectorSession session, IcebergTableHandle handle) {
        // Never resolve a captured empty CREATE handle to the latest positive snapshot.
        if (handle.snapshotId().isEmpty() && initialWriteSeed(session, handle).isPresent()) {
            if (handle.properties().containsKey(MEMBERSHIP_PROPERTY)) {
                throw new IllegalArgumentException("An empty CREATE cannot carry positive snapshot membership");
            }
            return Optional.empty();
        }
        var selected = lookup(session, new SchemaTableName(handle.schemaName(), handle.tableName()),
                handle.snapshotId().stream().mapToLong(Long::longValue).findFirst());
        String expected = handle.properties().get(MEMBERSHIP_PROPERTY);
        if (expected != null && selected.filter(value -> value.membershipDigest().equals(expected)).isEmpty()) {
            throw new IllegalStateException("Iceberg bound snapshot lost its original accepted membership");
        }
        return selected;
    }

    private void requireRetained(ConnectorSession session, RetainedIcebergSnapshot selected) {
        if (lookup(session, selected.key().table(), OptionalLong.of(selected.snapshot()))
                .filter(selected::equals).isEmpty()) {
            throw new SecurityException("Selected Iceberg version has lost exact original read authority");
        }
    }

    <T> T withTable(ConnectorSession session, RetainedIcebergSnapshot selected,
            IcebergRetainedFileScan.TableRead<T> read) {
        if (selectedInternal()) {
            try (var operation = enterSelectedRead(session)) {
                requireRetained(session, selected);
                return readTable(selected, read);
            }
        }
        return readTable(selected, read);
    }

    // Existing original format-private index maintenance is not an implicit
    // selected query grant. Its new owner must supply actual read authority.
    <T> T withTable(RetainedIcebergSnapshot selected, IcebergRetainedFileScan.TableRead<T> read) {
        if (selectedInternal()) throw new SecurityException("Selected Iceberg read requires an admitted query");
        return readTable(selected, read);
    }

    private <T> T readTable(RetainedIcebergSnapshot selected, IcebergRetainedFileScan.TableRead<T> read) {

        try {
            return IcebergRetainedFileScan.withTable(selected, stores, read);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot read the original Iceberg publication", failure);
        }
    }

    ConnectorSplitSource openSplits(ConnectorSession session, RetainedIcebergSnapshot selected,
            IcebergTableHandle handle,
            ConnectorReadSelection binding, Constraint constraint, SplitPlanningBudget budget) {
        if (!selectedInternal()) return openOriginalSplits(selected, handle, binding, constraint, budget);
        var permit = enterSelectedRead(session);
        try {
            requireRetained(session, selected);
            var original = openOriginalSplits(selected, handle, binding, constraint, budget);
            return selectedSplits(original, permit, () -> requireRetained(session, selected));
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, permit);
            throw failure;
        }
    }

    /** Serialize physical read and exact query permit release on this one owner. */
    static ConnectorSplitSource selectedSplits(ConnectorSplitSource original,
            org.pangrova.connector.api.query.ConnectorQueryOperation permit, Runnable recheck) {
        return new ConnectorSplitSource() {
            private boolean closed;

            @Override public synchronized List<org.pangrova.connector.api.metadata.ConnectorSplit> getNextBatch(
                    int size) {
                if (closed) throw new IllegalStateException("Selected Iceberg split source is closed");
                try {
                    recheck.run();
                    return original.getNextBatch(size);
                } catch (RuntimeException | Error failure) {
                    org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure, this::close);
                    throw failure;
                }
            }

            @Override public synchronized boolean isFinished() {
                return closed || original.isFinished();
            }

            @Override public synchronized void close() {
                if (closed) return;
                closed = true;
                org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, original::close, permit::close);
            }
        };
    }

    private ConnectorSplitSource openOriginalSplits(RetainedIcebergSnapshot selected, IcebergTableHandle handle,
            ConnectorReadSelection binding, Constraint constraint, SplitPlanningBudget budget) {
        try {
            boolean equality = authority.filter(owner -> owner.supportsRetainedIcebergEquality(selected)).isPresent();
            boolean mixed = authority.filter(owner -> owner.supportsRetainedIcebergMixed(selected)).isPresent();
            return IcebergRetainedFileScan.open(selected, stores, handle, constraint, budget, equality, mixed,
                    table -> {
                        if (binding != null) IcebergReadBinder.validate(table, handle, binding);
                        else IcebergReadBinder.validateSelected(table, handle);
                    });
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot read the original Iceberg publication", failure);
        }
    }

    ConnectorReadDiscovery discoverInitial(ConnectorMetadata metadata, ConnectorSession session,
            org.pangrova.connector.api.metadata.IcebergInitialWriteSeed seed) {
        var handle = initialHandle(session, seed);
        return new ConnectorReadDiscovery(metadata, handle, (caller, selected, check) -> {
            if (!handle.schemaName().equals(((IcebergTableHandle) selected).schemaName())
                    || !handle.tableName().equals(((IcebergTableHandle) selected).tableName())
                    || !seed.key().tenant().equals(caller.getProperties().get("tenant_id"))
                    || !session.getUser().equals(caller.getUser())
                    || !session.getCatalog().equals(caller.getCatalog())
                    || (selectedInternal() && session.getQueryAuthority().orElseThrow()
                        != caller.getQueryAuthority().orElseThrow())) {
                throw new SecurityException("Iceberg initial discovery belongs to another table or session");
            }
            requireSeedRetained(caller, seed);
            return bindInitial(caller, seed, handle, (IcebergTableHandle) selected, check);
        }, (kind, ref) -> withInitialTable(session, seed,
                table -> IcebergSnapshotResolver.resolveRefSnapshotId(table, kind, ref)));
    }

    private void requireSeedRetained(ConnectorSession caller,
            org.pangrova.connector.api.metadata.IcebergInitialWriteSeed seed) {
        // A later snapshot need not list the original empty metadata. Its CREATE
        // reservation is the authority for a read that was captured before the first append.
        var owner = authority.orElseThrow();
        if (!sessionKey(caller, owner, seed.key().table()).equals(seed.key())
                || !owner.deployment().equals(seed.catalog().deployment())
                || selectInitial(caller, owner, seed.key(), true).filter(seed::equals).isEmpty()) {
            throw new IllegalStateException("Original Iceberg empty view lost its retained seed");
        }
    }

    ConnectorReadSelection bindInitial(ConnectorSession session,
            org.pangrova.connector.api.metadata.IcebergInitialWriteSeed seed,
            IcebergTableHandle discovered, IcebergTableHandle requested, Consumer<Optional<TableIdentity>> check) {
        if (requested.snapshotId().isPresent() || requested.incrementalRange().isPresent()
                || !IcebergTableHandle.READ_MODE_FULL.equals(requested.readMode())
                || !seed.tableRoot().equals(requested.tableLocation())
                || !seed.metadataUri().equals(requested.metadataFileLocation())) {
            throw new IllegalArgumentException("Initial Iceberg view has only its exact empty selection");
        }
        return withInitialTable(session, seed,
                table -> IcebergReadBinder.bindDiscoveredData(table, discovered, requested, check));
    }

    ConnectorReadDiscovery discover(ConnectorMetadata metadata, ConnectorSession session,
            RetainedIcebergSnapshot head) {
        var handle = retainedHandle(session, head);
        return new ConnectorReadDiscovery(metadata, handle, (caller, selected, check) -> {
            var requested = (IcebergTableHandle) selected;
            if (!handle.schemaName().equals(requested.schemaName()) || !handle.tableName().equals(requested.tableName())
                    || !head.key().tenant().equals(caller.getProperties().get("tenant_id"))
                    || !session.getUser().equals(caller.getUser())
                    || !session.getCatalog().equals(caller.getCatalog())
                    || (selectedInternal() && session.getQueryAuthority().orElseThrow()
                        != caller.getQueryAuthority().orElseThrow())) {
                throw new SecurityException("Iceberg read discovery belongs to another table or session");
            }
            return bind(caller, head, requested, check);
        }, (kind, ref) -> withTable(session, head,
                table -> IcebergSnapshotResolver.resolveRefSnapshotId(table, kind, ref)));
    }

    ConnectorReadSelection bind(ConnectorSession session, RetainedIcebergSnapshot head, IcebergTableHandle requested,
            Consumer<Optional<TableIdentity>> check) {
        // Resolve table identity and the selected snapshot in the same discovered historical view.
        long snapshot = withTable(session, head, table -> {
            if (check != null) check.accept(Optional.of(IcebergReadBinder.liveIdentity(table.operations().current())));
            return IcebergReadBinder.selectedSnapshot(table, requested).snapshotId();
        });
        var selected = snapshot == head.snapshot() ? head
                : lookup(session, head.key().table(), OptionalLong.of(snapshot)).orElseThrow();
        if (!selected.tableUuid().equals(head.tableUuid()) || !selected.tableRoot().equals(head.tableRoot())) {
            throw new IllegalStateException("Iceberg table changed during snapshot selection");
        }
        if (IcebergTableHandle.READ_MODE_INCREMENTAL.equals(requested.readMode())) {
            throw new UnsupportedOperationException("Retained Iceberg publication needs one snapshot");
        }
        return withTable(session, selected, table -> IcebergReadBinder.bindRetainedData(table, requested,
                selected.membershipDigest()));
    }
}
