package org.pangrova.connector.paimon;

import org.apache.paimon.schema.TableSchema;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.PaimonRetainedFileScan.ScalarFile;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonServingCatalog.Selected;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.function.Function;

/** Scalar sources on the accepted main branch. No SDK catalog discovery or mutation authority. */
final class PaimonRetainedScalarIndex implements ConnectorIndexCapabilities {
    private final PaimonServingReads metadata;
    private final PaimonServingCatalog host;
    private final ConnectorSession session;
    private final String tenant;
    private final Map<String, String> config;
    private final Function<StorageProfile, ObjectStoreAccessorProvider> providers;
    private final SnapshotPinProvider pins;

    PaimonRetainedScalarIndex(PaimonServingReads metadata, PaimonServingCatalog host, ConnectorSession session,
            String tenant, Map<String, String> config, Function<StorageProfile, ObjectStoreAccessorProvider> providers,
            SnapshotPinProvider pins) {
        this.metadata = metadata;
        this.host = host;
        this.session = session;
        this.tenant = tenant;
        this.config = config;
        this.providers = providers;
        this.pins = pins;
    }

    @Override public Optional<SnapshotPinProvider> getSnapshotPinProvider() {
        return Optional.of(pins);
    }

    @Override public Optional<SnapshotAwareMetadata> getSnapshotAwareMetadata(String schema, String table) {
        if (!session.getSchema().equals(Optional.of(schema))) return Optional.empty();
        var key = new SourceTableKey(tenant, new SchemaTableName(schema, table));
        return host.select(session, key, OptionalLong.empty()).filter(this::eligible)
                .map(selected -> new Snapshots(key, selected.publication().root()));
    }

    @Override public Optional<PhysicalSourceOwner> validateSelectedSourceOwner(ConnectorReadSelection binding) {
        return source(binding).map(s -> PaimonServingCatalog.physicalOwner(s.publication().root()));
    }

    @Override public Optional<List<SnapshotDataFile>> selectedScalarFiles(ConnectorReadSelection binding) {
        return source(binding).map(this::files);
    }

    @Override public Optional<ColumnValueReader> getColumnValueReader(ConnectorReadSelection binding,
            List<SnapshotDataFile> requested) {
        return source(binding).map(selected -> {
            var allowed = new HashMap<String, ScalarFile>();
            var available = new HashMap<String, ScalarFile>();
            for (var file : inventory(selected)) available.put(file.file().path(), file);
            for (var file : requested) {
                var original = available.get(file.path());
                if (original == null || !file.equals(original.file())
                        || allowed.putIfAbsent(file.path(), original) != null) {
                    throw new IllegalArgumentException("Scalar request differs from accepted Paimon inventory");
                }
            }
            var root = selected.publication().root().scope().tableRoot();
            var location = PaimonObjectStoreCatalog.retainedRoute(config, root);
            return new PaimonRetainedColumnReader(session, host, selected, location,
                    () -> providers.apply(location.profile()), Map.copyOf(allowed));
        });
    }

    private Optional<Selected> source(ConnectorReadSelection binding) {
        var selected = metadata.scalarSource(session, binding);
        var root = selected.publication().root();
        if (!binding.physicalOwner().equals(Optional.of(PaimonServingCatalog.physicalOwner(root)))) {
            throw new IllegalStateException("Scalar source has another Paimon physical owner");
        }
        return eligible(selected) ? Optional.of(selected) : Optional.empty();
    }

    private boolean eligible(Selected selected) {
        var root = selected.publication().root();
        if (!session.getCatalog().equals(Optional.of(root.deployment().catalog()))
                || !session.getSchema().equals(Optional.of(root.schema())) || !tenant.equals(root.tenant())
                || !root.deployment().equals(selected.declaration().deployment())
                || !"main".equals(root.branch()) || selected.pendingAddition().isPresent()) return false;
        PaimonRetainedNativeSplit.catalog(root, selected.declaration());
        var schema = TableSchema.fromJson(selected.seed().json());
        return schema.primaryKeys().isEmpty() && schema.partitionKeys().isEmpty()
                && "parquet".equalsIgnoreCase(schema.options().get("file.format"))
                && schema.id() == root.schemaId()
                && PaimonTableIdentity.schemaFingerprint(schema).equals(root.schemaFingerprint());
    }

    private List<SnapshotDataFile> files(Selected selected) {
        return inventory(selected).stream().map(ScalarFile::file).toList();
    }

    static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("Cancelled retained Paimon index inspection");
        }
    }

    private List<ScalarFile> inventory(Selected selected) {
        var publication = selected.publication();
        var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "scalar-inventory");
        var budget = SplitPlanningBudget.standard();
        Runnable checkpoint = () -> {
            checkInterrupted();
            budget.check(0);
        };
        var location = PaimonObjectStoreCatalog.retainedRoute(config, publication.root().scope().tableRoot());
        checkpoint.run();
        host.pin(session, publication, owner);
        try {
            var accepted = host.acceptedRequest(session, publication, owner);
            if (!publication.equals(accepted.accepted())) {
                throw new IllegalStateException("Paimon index inventory publication changed");
            }
            var members = publication.sdkMembers(
                    start -> host.members(session, publication, owner, start, PaimonRetainedFileRead.MAX_BATCH), checkpoint);
            try (var scan = PaimonRetainedFileScan.openOrdered(accepted, members, location,
                    () -> providers.apply(location.profile()), value -> host.validate(session, value, owner), checkpoint)) {
                budget.check(scan.splits().size());
                var selectedFiles = scan.scalarFiles(checkpoint);
                var expected = selectedFiles.iterator();
                scan.visitNativeCandidates(selected.declaration(), checkpoint, candidates -> {
                    var admitted = host.requireFiles(session, publication, owner, candidates);
                    if (admitted.size() != candidates.size()) {
                        throw new IllegalStateException("Incomplete Paimon scalar receipt cohort");
                    }
                    for (int i = 0; i < candidates.size(); i++) {
                        var file = admitted.get(i);
                        var original = expected.next();
                        if (!file.publication().equals(publication) || !file.candidate().equals(candidates.get(i))
                                || !file.member().uri().equals(original.file().path())
                                || !file.member().sha256().equals(original.original().sha256())) {
                            throw new IllegalStateException("Paimon scalar file receipt changed");
                        }
                    }
                });
                if (members.hasNext() || expected.hasNext()) {
                    throw new IllegalStateException("Unconsumed Paimon scalar receipts");
                }
                return selectedFiles;
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot verify Paimon scalar inventory", failure);
        } finally {
            host.revoke(session, publication, owner);
        }
    }

    private final class Snapshots implements SnapshotAwareMetadata {
        private final SourceTableKey key;
        private final PaimonRetainedPublication.Root root;

        Snapshots(SourceTableKey key, PaimonRetainedPublication.Root root) {
            this.key = key;
            this.root = root;
            if (!key.table().table().equals(root.table())) throw new SecurityException("Wrong Paimon table");
        }

        private Selected select(String token) {
            OptionalLong version = OptionalLong.empty();
            if (token != null) {
                long id = Long.parseLong(token);
                if (id <= 0 || !Long.toString(id).equals(token)) throw new IllegalArgumentException("Invalid snapshot");
                version = OptionalLong.of(id);
            }
            var selected = host.select(session, key, version).orElseThrow(() ->
                    new SnapshotExpiredException(token, "Paimon scalar snapshot is unavailable"));
            if (!root.equals(selected.publication().root()) || !eligible(selected)
                    || (version.isPresent() && version.getAsLong() != selected.publication().snapshot())) {
                throw new IllegalStateException("Paimon scalar snapshot differs from authorized source");
            }
            return selected;
        }

        @Override public Optional<String> currentSnapshotId() {
            return Optional.of(Long.toString(select(null).publication().snapshot()));
        }

        @Override public Optional<CurrentSnapshotFiles> currentSnapshotFiles() {
            var selected = select(null);
            return Optional.of(new CurrentSnapshotFiles(Long.toString(selected.publication().snapshot()),
                    files(selected)));
        }

        @Override public List<SnapshotDataFile> listFilesAtSnapshot(String snapshotId) {
            return files(select(java.util.Objects.requireNonNull(snapshotId)));
        }

        @Override public boolean snapshotAppliesDeletes(String snapshotId) {
            // Only the exact raw append plan with no deletion files proves visibility.
            listFilesAtSnapshot(snapshotId);
            return false;
        }

        @Override public SnapshotRelation relation(String left, String right) {
            var from = select(java.util.Objects.requireNonNull(left)).publication();
            var to = select(java.util.Objects.requireNonNull(right)).publication();
            // The catalog admits a single main-branch chain with parent N-1 on this immutable root.
            if (from.equals(to)) return SnapshotRelation.SAME;
            if (from.snapshot() == to.snapshot()) throw new IllegalStateException("Ambiguous Paimon snapshot");
            return from.snapshot() < to.snapshot() ? SnapshotRelation.LEFT_ANCESTOR : SnapshotRelation.RIGHT_ANCESTOR;
        }

        @Override public SnapshotAdvance observeAdvance(String from, String to) {
            var relation = relation(from, to);
            if (relation != SnapshotRelation.LEFT_ANCESTOR) return SnapshotAdvance.noAdvance(relation);
            var target = inventory(select(to));
            return new SnapshotAdvance(relation, target.stream().map(ScalarFile::file).toList(),
                    delta(inventory(select(from)), target));
        }

        @Override public SnapshotFileDelta diffFiles(String from, String to) {
            return delta(from == null ? List.of() : inventory(select(from)),
                    inventory(select(java.util.Objects.requireNonNull(to))));
        }
    }

    static SnapshotFileDelta delta(List<ScalarFile> prior, List<ScalarFile> target) {
        var originals = new HashMap<String, ScalarFile>();
        var before = new HashMap<String, SnapshotDataFile>();
        var after = new HashMap<String, SnapshotDataFile>();
        for (var item : prior) {
            if (originals.putIfAbsent(item.file().path(), item) != null) {
                throw new IllegalStateException("Duplicate Paimon scalar path in the original inventory");
            }
            before.put(item.file().path(), item.file());
        }
        for (var item : target) {
            var file = item.file();
            var old = originals.get(file.path());
            if (old != null && !old.original().equals(item.original())) {
                throw new IllegalStateException("Paimon path was rebound to another immutable data revision");
            }
            if (old != null && !old.file().equals(file)) {
                throw new IllegalStateException("Physical statistics changed for the same immutable Paimon file");
            }
            if (after.putIfAbsent(file.path(), file) != null) {
                throw new IllegalStateException("Duplicate Paimon scalar path in the target inventory");
            }
        }
        return SnapshotFileDelta.between(before, after);
    }
}
