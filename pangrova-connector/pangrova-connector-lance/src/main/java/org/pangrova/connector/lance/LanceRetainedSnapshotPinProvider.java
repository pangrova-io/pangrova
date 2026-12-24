package org.pangrova.connector.lance;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;

import java.security.MessageDigest;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

/** Holds an accepted Pangrova-owned manifest, never an SDK latest version or external dataset. */
final class LanceRetainedSnapshotPinProvider implements SnapshotPinProvider {
    private final String catalog;
    private final String warehouse;
    private final String tenant;
    private final ConnectorSession session;
    private final Supplier<LanceCatalogStore> store;
    private final NativeDatasetControlPlane control;

    LanceRetainedSnapshotPinProvider(String catalog, String warehouse, ConnectorSession session,
            Supplier<LanceCatalogStore> store, NativeDatasetControlPlane control) {
        this.catalog = catalog;
        this.warehouse = warehouse;
        this.session = session;
        this.tenant = LanceSessionIdentity.tenant(session);
        this.store = store;
        this.control = control;
    }

    @Override public void pinRetainedSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, TableIdentity expected) {
        var key = key(catalogName, schema, table, expected);
        // The typed route owns its original Dataset pin and independently signed Native verification.
        if (pinTypedExtent(key, version(snapshot), expected, owner, Optional.empty(), Optional.empty())) return;
        // The hold precedes Native verification. On uncertain failure retain it for durable lifecycle recovery.
        verify(key, owner, store.get().retentionAuthority().pinRetainedSnapshot(
                key, version(snapshot), expected, owner));
    }

    @Override public void pinDeclaredPartition(String catalogName, String schema, String table, SnapshotPinOwner owner,
            TableIdentity expected, SourceRetentionIdentity publication) {
        pinDeclaredPartition(catalogName, schema, table, owner, expected, publication, Optional.empty());
    }

    @Override
    public void pinDeclaredPartitionForWorker(String catalogName, String schema, String table, SnapshotPinOwner owner,
            TableIdentity expected, SourceRetentionIdentity publication,
            NativeDatasetControlPlane.RetainedReadWorker worker) {
        pinDeclaredPartition(catalogName, schema, table, owner, expected, publication, Optional.of(worker));
    }

    private void pinDeclaredPartition(String catalogName, String schema, String table, SnapshotPinOwner owner,
            TableIdentity expected, SourceRetentionIdentity publication,
            Optional<NativeDatasetControlPlane.RetainedReadWorker> worker) {
        var key = key(catalogName, schema, table, expected);
        owner.requireTrainingDataset();
        if (!expected.location().startsWith("oss://")
                || !publication.schemaSha256().equals(expected.schemaFingerprint())) {
            throw new IllegalArgumentException("Declared Lance partitions require their original OSS provider");
        }
        if (pinTypedExtent(key, publication.version(), expected, owner, Optional.of(publication), worker)) return;
        var authority = store.get().retentionAuthority();
        var accepted = authority.pinRetainedSnapshot(key, publication, owner);
        if (!SourceRetentionIdentity.from(accepted.reference()).equals(publication)
                || !accepted.table().tableId().equals(expected.formatTableUuid())
                || !accepted.table().datasetUri().equals(expected.location())) {
            throw new IllegalStateException("Retained Lance partition differs from its declared publication");
        }
        var cursor = control.openRetainedPartitionCursor(session, key, owner, accepted.reference()).orElseThrow(
                () -> new IllegalStateException("The original Native Lance partition authority is unavailable"));
        var budget = SplitPlanningBudget.standard();
        worker.ifPresent(cursor::requireWorker);
        var page = cursor.page(OptionalLong.empty(), 1, budget);
        verifyPage(accepted, page);
        budget.check(0);
    }

    private boolean pinTypedExtent(SourceTableKey key, long version, TableIdentity expected, SnapshotPinOwner owner,
            Optional<SourceRetentionIdentity> declared, Optional<NativeDatasetControlPlane.RetainedReadWorker> worker) {
        if (!owner.isTrainingDataset()
                || !(store.get().retentionAuthority()
                        instanceof org.pangrova.protocol.catalog.SourceExactClosureAuthority exact)) {
            return false;
        }
        var current = session.getQueryAuthority().filter(authority -> !authority.isClosed());
        if (current.isEmpty()) return false; // Generic metadata authority still rejects an unqualified typed PIN.
        var scope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(
                current.orElseThrow().queryId(), tenant,
                new org.pangrova.connector.api.metadata.table.QualifiedTableName(catalog, key.table().schema(),
                        key.table().table()));
        var typed = exact.retainedExtentTrainingDeclaration(scope, version, expected);
        if (typed.isEmpty()) return false; // The original exact catalog identified a non-extent publication.
        var identity = SourceRetentionIdentity.from(typed.orElseThrow().snapshot().reference());
        if (declared.isPresent() && !declared.orElseThrow().equals(identity)) {
            throw new IllegalStateException("Typed Dataset declaration differs from its exact historical source");
        }
        var pinned = control.pinRetainedExtentDatasetSnapshot(session, key, version, expected,
                owner, Optional.of(identity), worker).orElseThrow(() ->
                        new IllegalStateException("Original typed Dataset Worker retention is unavailable"));
        if (!identity.equals(SourceRetentionIdentity.from(pinned.reference()))) {
            throw new IllegalStateException("Typed Dataset Worker pin differs from its exact publication");
        }
        return true;
    }

    @Override public void validateRetainedSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, TableIdentity expected) {
        var key = key(catalogName, schema, table, expected);
        var authority = store.get().retentionAuthority();
        var accepted = authority.validateRetainedSnapshot(key, version(snapshot), expected, owner);
        if (owner.isTrainingDataset()
                && authority instanceof org.pangrova.protocol.catalog.SourceExactClosureAuthority exact) {
            var identity = SourceRetentionIdentity.from(accepted.reference());
            var typed = exact.retainedExtentTrainingValidation(key, identity, owner);
            if (typed.isPresent()) {
                if (!identity.equals(SourceRetentionIdentity.from(typed.orElseThrow().snapshot().reference()))) {
                    throw new IllegalStateException("Typed Dataset validation differs from its exact existing owner");
                }
                return; // Metadata validation alone never grants a provider read.
            }
        }
        verify(key, owner, accepted);
    }

    @Override public void validateDeclaredRetainedSnapshot(String catalogName, String schema, String table,
            String snapshot, SnapshotPinOwner owner, TableIdentity expected) {
        var key = key(catalogName, schema, table, expected);
        store.get().retentionAuthority().validateRetainedSnapshot(
                key, version(snapshot), expected, owner.requireTrainingDataset());
    }

    @Override public void unpinRetainedSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, TableIdentity expected) {
        store.get().retentionAuthority().unpinRetainedSnapshot(
                key(catalogName, schema, table, expected), version(snapshot), expected, owner);
    }

    @Override public boolean revokeUnconfirmedRetainedSnapshot(String catalogName, String schema, String table,
            String snapshot, SnapshotPinOwner owner, TableIdentity expected) {
        // V168 records an immutable tombstone, even when the acquisition had not yet reached the catalog.
        unpinRetainedSnapshot(catalogName, schema, table, snapshot, owner, expected);
        return true;
    }

    private SourceTableKey key(String catalogName, String schema, String table, TableIdentity expected) {
        LanceSessionIdentity.requireTenant(session, tenant);
        if (!catalog.equals(catalogName) || !session.getCatalog().filter(catalogName::equals).isPresent()
                || !session.getSchema().filter(schema::equals).isPresent()
                || !"LANCE".equals(expected.format()) || !expected.hasFormatUuid()
                || !expected.location().startsWith(warehouse + "/")) {
            throw new IllegalArgumentException("Retained Lance snapshot differs from connector scope");
        }
        return new SourceTableKey(tenant, new SchemaTableName(schema, table));
    }

    private static long version(String token) {
        try {
            long version = Long.parseLong(token);
            if (version <= 0 || !Long.toString(version).equals(token)) {
                throw new NumberFormatException("Non-canonical version");
            }
            return version;
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("Retained Lance snapshot needs a positive version", invalid);
        }
    }

    private void verify(SourceTableKey key, SnapshotPinOwner owner, SourceSnapshot accepted) {
        var budget = org.pangrova.connector.api.metadata.SplitPlanningBudget.standard();
        var snapshot = accepted.reference();
        var original = control.openRetainedPartitionCursor(session, key, owner, snapshot);
        boolean requiresOriginal = owner.isTrainingDataset() && snapshot.datasetUri().startsWith("oss://")
                && !snapshot.exactRevisionScopeSha256().isEmpty();
        var page = requiresOriginal
                ? original.orElseThrow(() -> new IllegalStateException(
                        "The original Native Lance partition authority is unavailable"))
                        .page(OptionalLong.empty(), 1, budget)
                : original.map(cursor -> cursor.page(OptionalLong.empty(), 1, budget)).orElseGet(() ->
                        control.scanPartitions(session, snapshot, OptionalLong.empty(), 1, budget));
        verifyPage(accepted, page);
    }

    private static void verifyPage(SourceSnapshot accepted,
            org.pangrova.connector.api.metadata.NativeDatasetScanPage page) {
        if (page.version() != accepted.table().version()
                || !MessageDigest.isEqual(page.schemaFingerprint(), accepted.table().schemaSha256())
                || !MessageDigest.isEqual(page.manifestSha256(), accepted.reference().manifestSha256())) {
            throw new IllegalStateException("Retained Lance manifest differs from accepted publication");
        }
        LanceSnapshotResolver.requireFirstPage(accepted.table().rows(), page);
    }

    // This is not index support. Index operations require their own incarnation-aware authority.
    @Override public void pinSnapshot(String catalogName, String schema, String table, String token,
            SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Use physical-incarnation-bound retention");
    }
    @Override public void validateSnapshotPin(String catalogName, String schema, String table, String token,
            SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Use physical-incarnation-bound retention");
    }
    @Override public void unpinSnapshot(String catalogName, String schema, String table, String token,
            SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Use physical-incarnation-bound retention");
    }
    @Override public List<String> getPinnedSnapshots(String catalogName, String schema, String table) {
        throw new UnsupportedOperationException("Index pin enumeration is unsupported");
    }
    @Override public List<SnapshotPinReference> getSnapshotPinsForIndex(String catalogName, String schema, String table,
            String indexId) {
        throw new UnsupportedOperationException("Index pin enumeration is unsupported");
    }
}
