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
        SecretResolver secrets, Optional<Path> plugins, MetaPaimonPrivateCreation privateCreation) implements PaimonSourceAuthority {
    MetaPaimonDatasets(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection projection,
            SecretResolver secrets, Optional<Path> plugins) { this(runtime,projection,secrets,plugins,null); }

    @Override public boolean privateCreate(org.pangrova.query.api.session.QuerySession session) {
        return privateCreation!=null && session.sqlSessionAdmission().filter(privateCreation::dataset).isPresent();
    }

    @Override public ObservedMetadata privateMetadata(SourceCatalogDeployment deployment,
            org.pangrova.query.api.session.QuerySession session,String schema,String table,long snapshot,String owner) {
        if (!privateCreate(session)) throw new SecurityException("Not the original private Dataset statement");
        var principal=session.userIdentity().principal();
        var tenant=session.tenantId();
        var access=new CoordinatorMetaCatalogAuthority(runtime).read(session.userIdentity());
        var d=projection.getCatalogDescriptor(deployment.catalog()).orElseThrow();
        require(access.principal().equals(principal) && access.tenant().equals(tenant)
                && deployment.incarnation().equals(d.incarnationId()) && deployment.revision()==d.revision());
        var namespace=projection.requirePrivatePaimonNamespace(tenant,d);
        var target=new MetaPaimonTables.Selection(access,principal,new QualifiedTableName(deployment.catalog(),schema,table),d,projection,namespace);
        var end=target.limit(CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session.sqlSessionAdmission().orElseThrow()));
        var row=runtime.paimonCatalog().privateDatasetCreate(tenant,principal,deployment.catalog(),deployment.incarnation(),
                deployment.revision(),schema,table,snapshot,owner,session.queryId(),end,access.workflow());
        target.requireRow(row);
        // The pre-enrollment response has no request fragments, URIs or membership. Use only native schema metadata.
        return metadataOnly(target,row,snapshot);
    }

    @Override public ObservedMetadata heldPrivateMetadata(SourceCatalogDeployment deployment, String tenant, String principal,
            String schema, String table, long snapshot, String owner) {
        var selected=selected(deployment,tenant,principal,schema,table,snapshot,SnapshotPinOwner.fromId(owner).requireTrainingDataset());
        require(selected.privateMetadata());
        return metadataOnly(selected.target(),selected.row(),snapshot);
    }

    private ObservedMetadata metadataOnly(MetaPaimonTables.Selection target,org.pangrova.metastore.client.PaimonCatalogClient.Schema row,long snapshot) {
        var result=PaimonSchema.installed(plugins,format->{
            var original=PaimonSchema.restore(format,target.descriptor().providerProperties(),row);
            var head=row.published().orElseThrow().bind(original.root());
            require(head.snapshot()==snapshot);
            return new ObservedMetadata(head,format.metadataSelection(head,original.seed()));
        });
        target.requireCurrent();
        return result;
    }

    @Override public void attestPrivateCreate(org.pangrova.query.api.session.QuerySession session,
            org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion version,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition definition, java.util.List<DatasetSourceHold> members) {
        if(!privateCreate(session) || !definition.privateSingletonQualification() || members.size()!=1) {
            throw new SecurityException("Missing exact private Dataset issuer");
        }
        var admission=session.sqlSessionAdmission().orElseThrow();
        var binding=CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        var access=new CoordinatorMetaCatalogAuthority(runtime).read(session.userIdentity());
        require(access.tenant().equals(session.tenantId()) && access.principal().equals(session.userIdentity().principal()));
        var row=MetaTrainingDatasets.privateCreateStatement(version,definition,members);
        var end=access.deadline().isBefore(binding.owner().anchor().expiresAt())?access.deadline():binding.owner().anchor().expiresAt();
        CoordinatorMetaSqlSessionAdmission.attestPrivateDataset(admission,runtime.sourceIssuerAuthority(),row,end,access.workflow());
    }

    private record Input(MetaPaimonTables.Selection target, Map<String, String> properties,
            MetaPaimonParent original, ObservedMetadata observed) {}

    private record Selected(MetaPaimonTables.Selection target, org.pangrova.metastore.client.PaimonCatalogClient.Schema row,
            CoordinatorMetaCatalogAuthority catalogs, boolean privateMetadata) {}

    private Selected selected(SourceCatalogDeployment deployment, String tenant, String principal, String namespace,
            String table, long snapshot, SnapshotPinOwner owner) {
        var catalogs = new CoordinatorMetaCatalogAuthority(runtime);
        var access = catalogs.read(tenant, principal);
        var source = new QualifiedTableName(deployment.catalog(), namespace, table);
        var descriptor = projection.getCatalogDescriptor(deployment.catalog()).orElseThrow();
        require(deployment.incarnation().equals(descriptor.incarnationId()) && deployment.revision() == descriptor.revision());
        boolean privateMetadata = descriptor.deploymentUse() == org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA;
        if (privateMetadata) require(owner != null);
        var target = privateMetadata ? new MetaPaimonTables.Selection(access, principal, source, descriptor,
                projection, projection.requirePrivatePaimonNamespace(tenant, descriptor))
                : new MetaPaimonRead(projection, secrets, plugins).target(access, source);
        var client = runtime.paimonCatalog();
        var row = privateMetadata
                ? client.privateDataset(tenant, principal, deployment.catalog(), deployment.incarnation(), deployment.revision(),
                        namespace, table, snapshot, owner.requireTrainingDataset().id(), access.deadline(), access.workflow())
                : client.dataset(tenant, principal, deployment.catalog(), deployment.incarnation(), deployment.revision(),
                        namespace, table, snapshot, access.deadline(), access.workflow());
        require(row.authorizationRevision() == access.revision() && row.nativeNamespace().equals(target.namespace()));
        target.requireCurrent();
        return new Selected(target, row, catalogs, privateMetadata);
    }

    private Input select(SourceCatalogDeployment deployment, String tenant, String principal, String namespace,
            String table, long snapshot, SnapshotPinOwner owner) {
        var selected = selected(deployment, tenant, principal, namespace, table, snapshot, owner);
        var target = selected.target();
        var row = selected.row();
        var access = target.access();
        var catalogs = selected.catalogs();
        var client = runtime.paimonCatalog();
        var properties = new MetaPaimonTables(catalogs, projection, secrets, plugins).resolved(target);
        var original = selected.privateMetadata()
                ? client.privateDatasetOriginal(row, owner.requireTrainingDataset().id(), access.deadline(), access.workflow())
                : client.datasetOriginal(row, access.deadline(), access.workflow());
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
        return select(deployment, tenant, principal, schema, table, snapshot, null).observed();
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
                reference.schema(), reference.table(), reference.snapshot(), identity);
        require(reference.equals(selected.original().publication().reference()));
        var current = active(reference, identity, preparing);
        require(current.hold().equals(prior.hold()) && current.phase() == prior.phase()
                && current.authorizationRevision() == selected.target().access().revision());
        selected.target().requireCurrent();
        return selected;
    }

    @Override public void pin(PaimonRetainedPublication publication, SnapshotPinOwner identity) {
        // confirmSourceHold performs ENTERED -> PINNED in the same group as the accepted version.
        var ref = publication.reference();
        if (projection.getCatalogDescriptor(ref.deployment().catalog()).orElseThrow().deploymentUse()
                != org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            require(publication.equals(reopen(ref, identity, true).original().publication()));
            return;
        }
        var prior = active(ref, identity, true);
        var checked = selected(ref.deployment(), ref.tenant(), prior.row().principal(), ref.schema(), ref.table(),
                ref.snapshot(), identity);
        // This is only the ENTERED -> PINNED metadata check, not permission to fetch even the first inventory page.
        var source = PaimonSchema.restoreOriginal(publication.root().scope(), checked.row());
        require(publication.equals(checked.row().published().orElseThrow().bind(source.root())));
        var current = active(ref, identity, true);
        require(current.hold().equals(prior.hold()) && current.phase() == prior.phase()
                && current.authorizationRevision() == checked.row().authorizationRevision());
        checked.target().requireCurrent();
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

    /**
     * Serving-port hold acquisition for the exact original Dataset owner. The caller's
     * authenticated tenant and principal must still match the durable owner row.
     */
    void pin(String tenant, String principal, PaimonRetainedPublication publication, SnapshotPinOwner identity) {
        require(identity.isTrainingDataset());
        var prior = owner(identity);
        require(prior.row().key().tenant().equals(tenant) && prior.row().principal().equals(principal));
        pin(publication, identity);
    }

    /** Serving-port revalidation of the exact retained Dataset publication and owner. */
    void validate(String tenant, String principal, PaimonRetainedPublication publication, SnapshotPinOwner identity) {
        require(identity.isTrainingDataset());
        var ref = publication.reference();
        var prior = owner(identity);
        require(prior.row().key().tenant().equals(tenant) && prior.row().principal().equals(principal));
        var selected = reopen(ref, identity, false);
        require(publication.equals(selected.original().publication()));
    }

    /** Serving-port release of the exact Dataset publication after its durable release claim exists. */
    void revoke(String tenant, String principal, PaimonRetainedPublication publication, SnapshotPinOwner identity) {
        require(identity.isTrainingDataset());
        var ref = publication.reference();
        var prior = owner(identity);
        require(prior.row().key().tenant().equals(tenant) && prior.row().principal().equals(principal));
        var source = prior.hold().source();
        var name = new QualifiedTableName(ref.deployment().catalog(), ref.schema(), ref.table());
        require(prior.row().key().tenant().equals(ref.tenant())
                && name.toString().equals(source.id())
                && source.snapshot().equals(Long.toString(ref.snapshot()))
                && source.uuid().equals(ref.tableUuid().toString())
                && source.location().equals(ref.tableRoot())
                && source.schemaFingerprint().equals(ref.schemaFingerprint())
                && prior.hold().readIdentity().equals(ref.readIdentity()));
        revoke(ref.tenant(), prior.hold());
    }

    private static void require(boolean selected) {
        if (!selected) throw new SecurityException("Paimon source differs from original accepted owner");
    }
}
