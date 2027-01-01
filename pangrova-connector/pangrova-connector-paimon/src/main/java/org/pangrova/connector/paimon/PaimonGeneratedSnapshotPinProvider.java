package org.pangrova.connector.paimon;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;

/** Only the independently retained generated-value owner on the original accepted serving route. */
final class PaimonGeneratedSnapshotPinProvider implements SnapshotPinProvider {
    private final String catalog;
    private final String tenant;
    private final ConnectorSession session;
    private final PaimonServingCatalog host;
    private final PaimonCatalogFormat format;
    private final Map<String, String> config;

    PaimonGeneratedSnapshotPinProvider(String catalog, String tenant, ConnectorSession session,
            PaimonServingCatalog host, PaimonCatalogFormat format, Map<String, String> config) {
        this.catalog = Objects.requireNonNull(catalog);
        this.tenant = Objects.requireNonNull(tenant);
        this.session = Objects.requireNonNull(session);
        this.host = Objects.requireNonNull(host);
        this.format = Objects.requireNonNull(format);
        this.config = Map.copyOf(config);
    }

    @Override public void pinRetainedSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, TableIdentity expected) {
        var key = key(catalogName, schema, table, owner, expected);
        var authority = session.getQueryAuthority().orElseThrow();
        try (var operation = authority.enterOperation()) {
            var selected = select(key, version(snapshot), expected);
            host.pin(session, selected.publication(), owner);
            host.validate(session, selected.publication(), owner);
        }
    }

    @Override public void validateRetainedSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, TableIdentity expected) {
        var key = key(catalogName, schema, table, owner, expected);
        var authority = session.getQueryAuthority().orElseThrow();
        try (var operation = authority.enterOperation()) {
            var selected = select(key, version(snapshot), expected);
            var publication = selected.publication();
            host.validate(session, publication, owner);
            var budget = SplitPlanningBudget.standard();
            Runnable checkpoint = () -> {
                budget.check(0);
                if (authority.isClosed()) throw new IllegalStateException("Paimon generated read scope closed");
            };
            var members = publication.sdkMembers(
                    start -> host.members(session, publication, owner, start, PaimonRetainedFileRead.MAX_BATCH), checkpoint);
            int[] confirmed = {0};
            // This is the original protected physical SDK inspection, not the ordinary merge-on-read
            // route or a Dataset qualification. The host confirms each actual SDK candidate.
            var observed = format.inspect(host.acceptedRequest(session, publication, owner), members, config,
                    selected.declaration(), value -> host.validate(session, value, owner), checkpoint,
                    candidates -> {
                        checkpoint.run();
                        confirmed[0] = Math.addExact(confirmed[0], candidates.size());
                        budget.check(confirmed[0]);
                        if (host.requireFiles(session, publication, owner, candidates).size() != candidates.size()) {
                            throw new IllegalStateException("Paimon generated candidate membership changed");
                        }
                    });
            if (members.hasNext() || observed.statistics().sourceWorkUnits() != confirmed[0]) {
                throw new IllegalStateException("Paimon generated read did not confirm the complete SDK selection");
            }
            requireSelection(publication, observed, expected);
            host.validate(session, publication, owner);
            checkpoint.run();
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot independently reopen the exact retained Paimon source", failure);
        }
    }

    @Override public void unpinRetainedSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner, TableIdentity expected) {
        var key = key(catalogName, schema, table, owner, expected);
        var authority = session.getQueryAuthority().orElseThrow();
        try (var operation = authority.enterOperation()) {
            // A same-name replacement or a newer head can never act as the previous publication.
            var exact = host.retainedGeneratedValuePublication(session, key, version(snapshot), owner, expected)
                    .orElseThrow(() -> new IllegalStateException("Original Paimon generated owner is absent"));
            host.revoke(session, exact, owner);
        }
    }

    @Override public boolean revokeUnconfirmedRetainedSnapshot(String catalogName, String schema, String table,
            String snapshot, SnapshotPinOwner owner, TableIdentity expected) {
        var key = key(catalogName, schema, table, owner, expected);
        var authority = session.getQueryAuthority().orElseThrow();
        try (var operation = authority.enterOperation()) {
            var exact = host.retainedGeneratedValuePublication(session, key, version(snapshot), owner, expected);
            if (exact.isEmpty()) return false;
            host.revoke(session, exact.orElseThrow(), owner);
            return true;
        }
    }

    private SourceTableKey key(String catalogName, String schema, String table,
            SnapshotPinOwner owner, TableIdentity expected) {
        owner.requireGeneratedValueGeneration();
        if (!catalog.equals(catalogName) || !session.getCatalog().equals(java.util.Optional.of(catalogName))
                || !session.getSchema().equals(java.util.Optional.of(schema))
                || !tenant.equals(session.getProperties().get("tenant_id"))
                || session.getUser() == null || session.getUser().isBlank()
                || !"PAIMON".equals(expected.format()) || !expected.hasFormatUuid()) {
            throw new IllegalArgumentException("Generated Paimon retained snapshot differs from its source scope");
        }
        return new SourceTableKey(tenant, new SchemaTableName(schema, table));
    }

    private PaimonServingCatalog.Selected select(SourceTableKey key, long snapshot, TableIdentity expected) {
        var selected = host.select(session, key, OptionalLong.of(snapshot)).orElseThrow(
                () -> new IllegalStateException("Original Paimon generated snapshot is unavailable"));
        var publication = selected.publication();
        var root = publication.root();
        if (snapshot != publication.snapshot() || !tenant.equals(root.tenant())
                || !catalog.equals(root.deployment().catalog()) || !root.schema().equals(key.table().schema())
                || !root.table().equals(key.table().table())
                || !root.deployment().equals(selected.declaration().deployment())) {
            throw new IllegalStateException("Original Paimon generated snapshot differs from its accepted scope");
        }
        requireSelection(publication, format.metadataSelection(publication, selected.seed()), expected);
        return selected;
    }

    private static void requireSelection(PaimonRetainedPublication publication, ConnectorReadSelection selection,
            TableIdentity expected) {
        new PaimonRetainedPublication.ObservedMetadata(publication, selection);
        if (!expected.equals(selection.schemaIdentity().orElseThrow().tableIdentity())
                || !selection.physicalOwner().equals(
                        java.util.Optional.of(PaimonRetainedPhysicalOwners.owner(publication.root())))) {
            throw new IllegalStateException("Generated Paimon source differs from its original accepted identity");
        }
    }

    private static long version(String token) {
        try {
            long parsed = Long.parseLong(token);
            if (parsed <= 0 || !Long.toString(parsed).equals(token)) throw new NumberFormatException();
            return parsed;
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("Generated Paimon retention needs a fixed positive version", invalid);
        }
    }

    // This provider is not ordinary index support, Dataset qualification or physical reclamation.
    @Override public void pinSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Use the independent typed generated retained source");
    }

    @Override public void unpinSnapshot(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Use the independent typed generated retained source");
    }

    @Override public void validateSnapshotPin(String catalogName, String schema, String table, String snapshot,
            SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Use the independent typed generated retained source");
    }

    @Override public List<String> getPinnedSnapshots(String catalogName, String schema, String table) {
        throw new UnsupportedOperationException("Index pin enumeration is unsupported");
    }

    @Override public List<SnapshotPinReference> getSnapshotPinsForIndex(String catalogName, String schema, String table,
            String indexId) {
        throw new UnsupportedOperationException("Index pin enumeration is unsupported");
    }
}
