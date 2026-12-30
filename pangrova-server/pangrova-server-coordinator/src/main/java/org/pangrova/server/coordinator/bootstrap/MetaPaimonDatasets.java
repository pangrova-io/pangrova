package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.TrainingDatasetClient.Phase;
import org.pangrova.metastore.client.TrainingDatasetClient.Row;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.ObservedMetadata;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Reference;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

/** A Paimon version is immutable. The Dataset's indexed source hold is its sole retention owner. */
record MetaPaimonDatasets(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<Path> plugins) implements PaimonSourceAuthority {
    private record Input(MetaPaimonTables.Selection target, Map<String, String> properties,
            MetaPaimonParent original, ObservedMetadata observed) {}

    private Input select(SourceCatalogDeployment deployment, String tenant, String principal, String namespace,
            String table, long snapshot) {
        var catalogs = new CoordinatorMetaCatalogAuthority(runtime);
        var access = catalogs.read(tenant, principal);
        var source = new QualifiedTableName(deployment.catalog(), namespace, table);
        var target = new MetaPaimonRead(projection, secrets, plugins).target(access, source);
        var descriptor = target.descriptor();
        require(deployment.incarnation().equals(descriptor.incarnationId())
                && deployment.revision() == descriptor.revision());
        var client = runtime.paimonCatalog();
        var row = client.dataset(tenant, principal, deployment.catalog(), deployment.incarnation(), deployment.revision(),
                namespace, table, snapshot, access.deadline(), access.workflow());
        require(row.authorizationRevision() == access.revision() && row.nativeNamespace().equals(target.namespace()));
        var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
        var original = client.datasetOriginal(row, access.deadline(), access.workflow());
        var result = PaimonSchema.installed(plugins, format -> {
            var schema = PaimonSchema.restore(format, properties, row);
            var publication = row.published().orElseThrow().bind(schema.root());
            var parent = new MetaPaimonParent(original.bind(publication), original.members());
            var observed = new ObservedMetadata(publication, format.metadataSelection(publication, schema.seed()));
            return new Input(target, properties, parent, observed);
        });
        target.requireCurrent();
        return result;
    }

    @Override public ObservedMetadata observe(SourceCatalogDeployment deployment, String tenant, String principal,
            String schema, String table, long snapshot) {
        return select(deployment, tenant, principal, schema, table, snapshot).observed();
    }

    private record Owner(Row row, DatasetSourceHold hold, Phase phase, long authorizationRevision) {}

    private Owner owner(SnapshotPinOwner identity) {
        var id = identity.requireTrainingDataset().id();
        var op = new MetaTrainingDatasets(() -> runtime).operation();
        var selected = op.client().paimonOwner(id, op.deadline(), op.workflow()).orElseThrow(
                () -> new IllegalStateException("Missing original accepted owner for Paimon Dataset"));
        var row = selected.row();
        var document = MetaTrainingDatasets.Document.decode(row);
        for (int i = 0; i < document.holds().size(); i++) {
            var hold = document.holds().get(i);
            if (id.equals(hold.owner())) {
                require(row.holds().get(i).paimon().orElseThrow().owner().equals(id));
                return new Owner(row, hold, row.holds().get(i).phase(), selected.authorizationRevision());
            }
        }
        throw new SecurityException("Inconsistent Paimon Dataset owner index");
    }

    private Owner active(Reference reference, SnapshotPinOwner identity, boolean preparing) {
        var owner = owner(identity);
        var row = owner.row();
        var source = owner.hold().source();
        var name = new QualifiedTableName(reference.deployment().catalog(), reference.schema(), reference.table());
        require(owner.phase() == Phase.PINNED || preparing && owner.phase() == Phase.ENTERED);
        require(row.control().stage() < DatasetLedger.Phase.RELEASING.ordinal()
                && row.expires().isAfter(java.time.Instant.now())
                && row.key().tenant().equals(reference.tenant()) && name.toString().equals(source.id())
                && source.snapshot().equals(Long.toString(reference.snapshot()))
                && source.uuid().equals(reference.tableUuid().toString())
                && source.location().equals(reference.tableRoot())
                && source.schemaFingerprint().equals(reference.schemaFingerprint())
                && owner.hold().readIdentity().equals(reference.readIdentity()));
        return owner;
    }

    private Input reopen(Reference reference, SnapshotPinOwner identity, boolean preparing) {
        var prior = active(reference, identity, preparing);
        var selected = select(reference.deployment(), reference.tenant(), prior.row().principal(),
                reference.schema(), reference.table(), reference.snapshot());
        require(reference.equals(selected.original().publication().reference()));
        var current = active(reference, identity, preparing);
        require(current.hold().equals(prior.hold()) && current.phase() == prior.phase()
                && current.authorizationRevision() == selected.target().access().revision());
        selected.target().requireCurrent();
        return selected;
    }

    @Override public void pin(PaimonRetainedPublication publication, SnapshotPinOwner identity) {
        // confirmSourceHold performs ENTERED -> PINNED in the same group as the accepted version.
        require(publication.equals(reopen(publication.reference(), identity, true).original().publication()));
    }

    @Override public PaimonRetainedPublication restore(Reference reference, SnapshotPinOwner identity) {
        return reopen(reference, identity, false).original().publication();
    }

    @Override public ConnectorReadSelection inspect(Reference reference, SnapshotPinOwner identity,
            Runnable checkpoint, Consumer<PaimonRetainedFileRead> visitor) {
        checkpoint.run();
        var source = reopen(reference, identity, false);
        var host = ConnectorServiceLease.captureHostContext();
        Runnable live = host.callback(() -> {
            checkpoint.run();
            source.target().requireCurrent();
        });
        Runnable requireOwner = host.callback(() -> {
            live.run();
            var owner = active(reference, identity, false);
            require(owner.authorizationRevision() == source.target().access().revision());
            live.run();
        });
        var result = PaimonSchema.installed(plugins, format -> inspect(format, source, live, requireOwner,
                file -> host.run(() -> visitor.accept(file))));
        requireOwner.run();
        return result;
    }

    private static ConnectorReadSelection inspect(PaimonCatalogFormat format, Input source, Runnable live,
            Runnable requireOwner, Consumer<PaimonRetainedFileRead> visitor) {
        var original = source.original();
        var deployment = source.target().descriptor();
        var declaration = new SourceCatalogDeclaration(original.publication().root().deployment(), deployment.provider(),
                deployment.properties(), deployment.allowedTenants(), deployment.storageContract());
        try {
            var result = format.inspectPaged(original.accepted(), original.members().iterator(), original::member,
                    source.properties(), declaration, publication -> {
                        require(publication.equals(original.publication()));
                        // A cached version or local deployment projection cannot keep a released owner alive.
                        requireOwner.run();
                    }, live, candidates -> {
                        requireOwner.run();
                        for (var candidate : candidates) {
                            live.run();
                            require(candidate.matchesFingerprint(declaration));
                            var receipts = candidate.ordinals().stream()
                                    .map(index -> original.members().get(Math.toIntExact(index))).toList();
                            visitor.accept(new PaimonRetainedFileRead(original.publication(), candidate, receipts));
                        }
                    });
            var expected = source.observed().selection();
            require(result.sourceIdentity().equals(expected.sourceIdentity())
                    && result.schemaIdentity().equals(expected.schemaIdentity())
                    && result.snapshotId().equals(expected.snapshotId())
                    && result.declaration().equals(expected.declaration()));
            return result;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CatalogBackendException("Interrupted while inspecting retained Paimon input", interrupted);
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new CatalogBackendException("Cannot inspect the retained Paimon version", failure);
        }
    }

    @Override public void revoke(String tenant, DatasetSourceHold hold) {
        var identity = SnapshotPinOwner.fromId(hold.owner()).requireTrainingDataset();
        if (!identity.id().equals(hold.owner())) throw new IllegalArgumentException("Noncanonical Dataset owner");
        var original = owner(identity);
        var ledger = DatasetLedger.decode(original.row());
        var claim = ledger.claims.get(identity.id());
        // A committed release claim fences all later reads. Its acknowledgement retires this exact hold.
        require(tenant.equals(original.row().key().tenant()) && original.hold().equals(hold)
                && (ledger.phase == DatasetLedger.Phase.RELEASING || ledger.phase == DatasetLedger.Phase.RETIRED)
                && claim != null && claim.hold().equals(hold));
    }

    private static void require(boolean selected) {
        if (!selected) throw new SecurityException("Paimon source differs from original accepted owner");
    }
}
