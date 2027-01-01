package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RetainedEventDataset;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.metastore.client.LanceScalarRead;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceServingSnapshots;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.HistoricalOwner;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedAcceptance;
import org.pangrova.metastore.client.RealtimeEventMergeClient;
import org.pangrova.metastore.client.RealtimeEventPostingClient.Call;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.StreamDefinitionClient;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ReadPlanningLimits;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority;
import org.pangrova.protocol.meta.v1.LanceClosedDataFile;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationRequest;
import org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation;
import org.pangrova.streaming.api.checkpoint.StreamState;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/** Only the serving Lance deployment can address the event history of a held Dataset. */
final class MetaEventSourceCatalog extends MetaNativeSourceCatalog
        implements ManagedSourceCatalog.SelectedNames, LanceServingSnapshots, LanceCompactionAuthority.Candidates,
        RealtimeEventHistoryAuthority, RealtimeMergeAuthority.Provider {
    private static final Duration RPC_BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;
    private final MetaLanceServingNames names;
    private final CatalogDescriptor descriptor;
    private final Optional<java.nio.file.Path> plugins;
    private final MetaRealtimeMerge.Dispatches dispatches;

    MetaEventSourceCatalog(CatalogDescriptor descriptor, MetaNativeDatasetAuthorities.EligibleReads eligible,
            MetaStageFileAuthority files, CoordinatorMetaRuntime runtime, MetaRealtimeMerge.Dispatches dispatches,
            Optional<java.nio.file.Path> plugins, MetaLanceServingNames names) {
        super(descriptor, eligible, files);
        this.runtime = runtime;
        this.descriptor = descriptor;
        this.plugins = plugins;
        this.names = java.util.Objects.requireNonNull(names);
        this.dispatches = dispatches;
    }

    private record OrdinarySelection(LanceDeclarationClient.Name name, LanceScalarRead.Ordinary original,
                                     SourceSnapshot snapshot) {}

    @Override
    public SourceSnapshot ordinarySnapshot(ConnectorSession session, SourceTableKey key, long version) {
        return names.authorized(session, cut -> ordinary(cut, session, key, version).snapshot());
    }

    private OrdinarySelection ordinary(MetaLanceServingNames.Cut cut, ConnectorSession session,
            SourceTableKey key, long version) {
        var table = key.table();
        var access = cut.access();
        if (version < 0 || !cut.tenant().equals(key.tenant())
                || !access.canAccessSchema(descriptor.name(), table.schema())
                || !access.canSelectTable(descriptor.name(), table.schema(), table.table())) throw denied();
        var query = session.getQueryAuthority().orElseThrow().queryId();
        var deadline = access.deadline();
        var call = new Call(runtime.sourceActor(deadline), deadline, access.workflow());
        var admission = admitted(query, cut.principal(), key, call);
        if (admission.revision() != access.revision()) throw denied();
        var name = new LanceDeclarationClient.Name(cut.tenant(), cut.principal(), access.revision(),
                descriptor.name(), descriptor.incarnationId(), descriptor.revision(), table.schema(), table.table());
        var choice = runtime.sourcePublicationAuthority().lanceDeclarations().scalarPlanning(
                runtime.sourceActor(deadline), name, query, admission.acceptance(), version, deadline, access.workflow());
        if (!(choice instanceof LanceScalarRead.Ordinary original) || original.nameBinding().isPresent()
                || original.btree().isPresent() || original.version() <= 0
                || version != 0 && version != original.version()) throw denied();
        var source = original.source();
        if (!source.tenant().equals(key.tenant()) || !source.schema().equals(table.schema())
                || !source.table().equals(table.table())) throw denied();
        var reference = ordinaryReference(descriptor, original);
        var initial = new SourceTableState(key, source.tableId(), source.datasetUri(), source.generation(), 1, 0, 0,
                reference.schemaSha256(), original.document().toByteArray());
        var selected = MetaLanceCreation.installed(plugins,
                format -> format.project(descriptor.name(), initial, original.version(), original.rows()));
        if (selected.revision() != original.headRevision()) throw denied();
        return new OrdinarySelection(name, original, new SourceSnapshot(selected, reference));
    }

    static AcceptedSourceSnapshot ordinaryReference(CatalogDescriptor descriptor, LanceScalarRead.Ordinary original) {
        var source = original.source();
        if (original.nameBinding().isPresent() || original.btree().isPresent()
                || !source.datasetUri().startsWith("s3://") || !descriptor.name().equals(source.catalog())
                || !descriptor.incarnationId().equals(source.deploymentIncarnation())
                || descriptor.revision() != source.deploymentRevision()
                || !OrdinaryPublicationStorage.declarationScope(descriptor, source.datasetUri())
                        .equals(source.exactStorageScopeSha256())) throw denied();
        return new AcceptedSourceSnapshot(descriptor.sourceDeclaration().deployment(), source.tenant(),
                source.tableId(), source.generation(), source.datasetUri(), original.version(),
                "_pangrova/prepared/" + original.fingerprint() + ".manifest",
                HexFormat.of().parseHex(original.manifest().sha256()), HexFormat.of().parseHex(original.schemaSha256()),
                original.manifest().revision().sizeBytes(), "V2", original.fingerprint(), descriptor.revision(),
                source.exactStorageScopeSha256());
    }

    @Override
    public AcceptedSourceClosure ordinaryClosure(ConnectorSession session, SourceTableKey key,
            AcceptedSourceSnapshot snapshot) {
        return names.authorized(session, cut -> {
            var selected = ordinary(cut, session, key, snapshot.version());
            var catalog = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor);
            if (!SourceSnapshotCodec.encode(snapshot, catalog).equals(
                    SourceSnapshotCodec.encode(selected.snapshot().reference(), catalog))) throw denied();
            var original = selected.original();
            var source = original.source();
            var expected = new LanceDeclarationClient.Observed(source.generation(), original.headRevision(),
                    original.version(), original.rows(), ByteString.copyFrom(snapshot.schemaSha256()),
                    original.document(), original.uuid(), source.tableId(), source.datasetUri(),
                    source.exactStorageScopeSha256(), Sha256Digests.sha256Hex(selected.snapshot().table().payload()),
                    Optional.of(new LanceDeclarationClient.Parent(original.fingerprint(), original.manifest())));
            var access = cut.access();
            var members = runtime.sourcePublicationAuthority().lanceDeclarations().originalMembers(
                    runtime.sourceActor(access.deadline()), selected.name(), expected, access.deadline(), access.workflow());
            if (!members.indexes().isEmpty()) throw denied();
            var scope = new CatalogObjectMembership.Scope(expected.storageScope(), expected.uri());
            var required = members.data().stream().map(member ->
                    new CatalogObjectMembership.Required(member.uri(), member.revision().sizeBytes()));
            var checked = CatalogObjectMembership.verifyExact(scope, required.iterator(), members.data().iterator());
            return new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), original.manifest(),
                    checked.objectCount(scope), checked.digest(scope));
        });
    }

    @Override public List<String> selectedSchemaNames(ConnectorSession session) {
        return names.authorized(session, cut -> cut.visible().schemas());
    }

    @Override public List<SchemaTableName> selectedTables(ConnectorSession session, Optional<String> schema) {
        return names.authorized(session, cut -> cut.visible().tables(schema));
    }

    @Override
    public Optional<LanceCompactionAuthority.Candidate> compactionCandidate(ConnectorSession session,
            SourceTableKey key, String tableId, String location) {
        return names.authorized(session, cut -> {
            var table = key.table();
            var access = cut.access();
            if (!cut.tenant().equals(key.tenant()) || !session.getSchema().equals(Optional.of(table.schema()))
                    || !access.canCompact(descriptor.name(), table.schema(), table.table())) {
                throw new SecurityException("Lance maintenance requires SELECT and ALTER on the registered table");
            }
            var name = new LanceDeclarationClient.Name(cut.tenant(), cut.principal(), access.revision(),
                    descriptor.name(), descriptor.incarnationId(), descriptor.revision(), table.schema(), table.table());
            var deadline = access.deadline();
            var selected = runtime.sourcePublicationAuthority().lanceDeclarations().compactionCandidate(
                    runtime.sourceActor(deadline), name, tableId, location, deadline, access.workflow());
            var head = selected.head();
            if (!head.storageScope().equals(OrdinaryPublicationStorage.declarationScope(descriptor, location))) {
                throw new SecurityException("Lance maintenance deployment changed");
            }
            var initial = MetaLanceInsert.declaration(key, head);
            var current = MetaLanceCreation.installed(plugins,
                    format -> format.project(descriptor.name(), initial, head.version(), head.rows()));
            if (!head.payloadSha256().equals(Sha256Digests.sha256Hex(current.payload()))) {
                throw new SecurityException("Lance candidate differs from the accepted head");
            }
            return Optional.of(new LanceCompactionAuthority.Candidate(current, selected.members()));
        });
    }

    @Override
    public RealtimeMergeAuthority realtimeMergeAuthority() {
        return new MetaRealtimeMerge(this, runtime, dispatches);
    }

    org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted(String tenant,
            RealtimeEventPublicationObservation row) {
        return MetaRealtimeEventPublication.accepted(descriptor, tenant, row);
    }

    Call call(long deadlineMs) {
        var expiry = Instant.ofEpochMilli(deadlineMs);
        var workflow = MetaCallDeadline.start(expiry, RPC_BUDGET);
        return new Call(runtime.sourceActor(expiry), expiry, workflow);
    }

    record Selected(RealtimeEventMergeClient.Original original, String execution) {}

    private record Admission(DdlOwner owner, String acceptance, long revision) {
        boolean sameOwner(Admission current) {
            return acceptance.equals(current.acceptance()) && revision == current.revision()
                    && MetaEventHistoryPin.sameAuthority(owner, current.owner());
        }
    }

    private Admission admitted(String queryId, String principal, SourceTableKey key, Call call) {
        var table = key.table();
        var tenant = key.tenant();
        var deployment = deployment();
        var end = call.deadline();
        var wf = call.workflow();
        var anchor = runtime.currentReadOwner(queryId, end, wf);
        var owner = MetaQueryOwner.from(runtime).requireOwner(anchor, queryId, end);
        var subject = new SourceIssuerIntentCodec.Owner(tenant, principal);
        var issuer = runtime.sourceIssuerAuthority();
        var provider = runtime.queryJournalProviderAuthority();
        try {
            var acceptance = runtime.issuerQueryJournalAuthority().readQueryHistory(issuer, subject, queryId,
                    issuer.currentIssuerActor(end, wf), provider, provider.currentProviderActor(end, wf), end, wf);
            var expected = new HistoricalOwner(queryId, anchor.ownerId(), anchor.ownerIncarnation(),
                    anchor.fencingToken(), owner.coordinatorCertificate(), owner.enrollmentRevision());
            if (!(acceptance instanceof VerifiedAcceptance accepted) || !expected.equals(accepted.record().owner())
                    || !subject.equals(accepted.record().subject()) || accepted.record().terminal().isPresent()
                    || accepted.committedWrite(wf).isPresent()) throw denied();
            var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT,
                    deployment.catalog(), table.schema(), table.table());
            var permission = runtime.sourceCatalogAuthority().readCatalogAcl(tenant, principal, Optional.of(check),
                    OptionalLong.empty(), end, wf);
            if (!(permission instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl acl)
                    || !acl.observation().authorized()) throw denied();
            var authority = acl.observation();
            var catalog = authority.findCatalog(deployment.catalog()).orElseThrow(MetaEventSourceCatalog::denied);
            if (!"lance".equals(catalog.provider()) || !catalog.incarnation().equals(deployment.incarnation())
                    || catalog.revision() != deployment.revision()) throw denied();
            acl.requireLive();
            return new Admission(owner, accepted.record().accepted().acceptanceSha256(),
                    authority.authorizationRevision());
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot verify the admitted event history operation", failure);
        }
    }

    @Override
    public AdmittedBase historyBase(ConnectorSession session, SourceTableKey key, RetainedEventDataset dataset) {
        var query = session.getQueryAuthority().orElseThrow();
        var deployment = deployment();
        if (query.isClosed() || !session.getCatalog().equals(Optional.of(deployment.catalog()))
                || !session.getSchema().equals(Optional.of(key.table().schema()))
                || !key.tenant().equals(session.getProperties().get("tenant_id"))
                || !key.tenant().equals(dataset.tenant())) throw denied();
        var call = call(Instant.now().plus(RPC_BUDGET).toEpochMilli());
        var admission = admitted(query.queryId(), session.getUser(), key, call);
        var request = ReadRealtimeEventPublicationRequest.newBuilder().setTenant(key.tenant())
                .setPrincipal(session.getUser()).setCatalog(deployment.catalog())
                .setCatalogIncarnation(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setSchema(key.table().schema()).setTable(key.table().table())
                .setResolveAuthorizationRevision(admission.revision()).build();
        var row = runtime.streamDefinitions().eventPostings().historyBase(call, request,
                admission.owner(), admission.acceptance(), dataset);
        var base = MetaRealtimeEventPublication.accepted(descriptor, key.tenant(), row);
        if (row.hasMergedData()) member(row, row.getMergedData(), "data/");
        var declaration = new SourceTableState(key, base.tableId(), base.datasetUri(), base.generation(),
                1, 0, 0, base.schemaSha256(), row.getCurrentEventStep().toByteArray());
        var selected = MetaLanceCreation.installed(plugins, format -> {
            var head = format.project(deployment.catalog(), declaration, base.version(), row.getRows());
            var shape = format.restore(deployment.catalog(), declaration);
            var original = new SourceSnapshot(head, base);
            return new AdmittedBase(original, binding -> MetaEventHistoryPin.issue(runtime, query, session.getUser(),
                    admission.revision(), original, shape, row, binding, () -> {
                        var fresh = call(Instant.now().plus(RPC_BUDGET).toEpochMilli());
                        var current = admitted(query.queryId(), session.getUser(), key, fresh);
                        if (!admission.sameOwner(current)) throw denied();
                        var verified = runtime.streamDefinitions().eventPostings().historyBase(fresh, request,
                                current.owner(), current.acceptance(), dataset);
                        if (!MetaEventHistoryPin.sameOriginal(row, verified)) throw denied();
                        fresh.workflow().requireLive();
                    }));
        });
        call.workflow().requireLive();
        if (query.isClosed()) throw denied();
        return selected;
    }

    Selected select(String queryId, String principal, RealtimeEventHistoryAuthority.Selection selection, Call call) {
        var base = selection.base();
        var table = selection.key().table();
        var tenant = base.tenant();
        var deployment = deployment();
        if (!deployment.equals(base.deployment()) || selection.dataset().isEmpty()
                || !base.datasetUri().startsWith("s3://")) throw denied();
        var end = call.deadline();
        var wf = call.workflow();
        var admission = admitted(queryId, principal, selection.key(), call);
        try {
            var scope = new StreamDefinitionClient.Scope(tenant, principal, admission.revision());
            var rows = runtime.metadataScope().readList(MetadataListRequest.streamDefinitions(
                    StreamState.READ_SCHEMA, scope, Optional.of(selection.stream())), end, wf);
            if (rows.size() != 1) throw denied();
            var row = rows.get(0);
            if (!selection.stream().equals(row.name()) || !selection.checkpoint().equals("stream:" + row.checkpoint())
                    || !row.table().equals(new StreamDefinitionClient.Table(deployment.catalog(),
                            table.schema(), table.table()))) throw denied();
            var history = new MetaCdcHistory(scope, row, (through, before) ->
                    runtime.streamDefinitions().readCommits(scope, row, through, before, end, wf));
            var held = history.originalCommit(selection.commitFingerprint());
            if (held.checkpoint().provenEmptyEvents() || !held.checkpoint().cdcSource().physicalSource()
                    .equals(Optional.of(selection.source()))) throw denied();
            wf.requireLive();
            return new Selected(new RealtimeEventMergeClient.Original(admission.owner(),
                    admission.acceptance(), admission.revision(), principal,
                    selection, row.checkpoint(), held.ordinal()), held.checkpoint().queryId());
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot verify the admitted event history operation", failure);
        }
    }

    @Override
    public org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeMergeTarget realtimeMergeTarget(
            ConnectorSession session, RealtimeEventHistoryAuthority.Selection selection, FrozenStage frozen, ReadPlanningLimits limits) {
        if (selection.base().version() != 2 || selection.dataset().orElseThrow().manifestSha256().isEmpty()
                || !frozen.nextStageSha256().isEmpty()) throw denied();
        var held = retained(session, selection, Optional.empty(), limits);
        if (!held.mergeStage().equals(frozen.original()) || held.head().getRows() != 0) throw denied();
        var base = selection.base();
        var original = new org.pangrova.connector.api.metadata.SourceTableState(selection.key(), base.tableId(),
                base.datasetUri(), base.generation(), 1, 0, 0, base.schemaSha256(), held.declaration().toByteArray());
        return MetaLanceCreation.installed(plugins, format ->
                format.realtimeSuccessor(deployment().catalog(), original, base, held.mergeStage().rows()));
    }

    private RealtimeEventMergeClient.Held retained(ConnectorSession session, RealtimeEventHistoryAuthority.Selection selection,
            Optional<RealtimeEventMergeClient.Cursor> cursor, ReadPlanningLimits limits) {
        limits.requireCurrent();
        var query = session.getQueryAuthority().orElseThrow();
        var base = selection.base();
        if (query.isClosed() || !session.getCatalog().equals(Optional.of(deployment().catalog()))
                || !base.tenant().equals(session.getProperties().get("tenant_id"))) throw denied();
        var call = call(limits.deadlineEpochMs());
        var selected = select(query.queryId(), session.getUser(), selection, call);
        var held = runtime.streamDefinitions().eventPublications().merges()
                .read(call, selected.original(), selected.execution(), cursor);
        var row = held.head();
        var hex = HexFormat.of();
        if (!row.getTableId().equals(base.tableId())
                || !row.getUri().equals(base.datasetUri()) || row.getGeneration() != base.generation()
                || !row.getScopeSha256().equals(ByteString.copyFrom(hex.parseHex(base.exactRevisionScopeSha256())))
                || !row.getMembership().equals(ByteString.copyFrom(hex.parseHex(base.membershipId())))
                || !row.getSchemaSha256().equals(ByteString.copyFrom(base.schemaSha256()))
                || base.version() != (row.hasMergedData() ? 3 : 2)
                || !row.getManifest().getSha256().equals(ByteString.copyFrom(base.manifestSha256()))
                || base.manifestSize() != row.getManifest().getSizeBytes()) throw denied();
        call.workflow().requireLive();
        if (query.isClosed()) throw denied();
        return held;
    }

    @Override
    public RealtimeEventHistoryAuthority.HeldPage readRetainedEventStagePage(ConnectorSession session, RealtimeEventHistoryAuthority.Selection selection, String after, int limit,
            ReadPlanningLimits limits) {
        var held = retained(session, selection, Optional.of(new RealtimeEventMergeClient.Cursor(after, limit)), limits);
        var base = selection.base();
        var row = held.head();
        var manifest = MetaRealtimeEventPublication.exact(row, row.getManifest(), base.manifestRelativePath());
        var transaction = member(row, row.getTransaction(), "_transactions/");
        List<ExactReceipt> data = row.hasMergedData() ? List.of(member(row, row.getMergedData(), "data/")) : List.of();
        var page = new RealtimeEventHistoryAuthority.Page(selection.commitFingerprint(), SourceRetentionIdentity.from(base), selection.source(),
                selection.stream(), selection.checkpoint(), held.stages(), held.next(), transaction, data);
        page.requireSelection(selection, after, limit, limits);
        return new HeldPage(base, manifest, page);
    }

    private static ExactReceipt member(RealtimeEventPublicationObservation row, LanceClosedDataFile file, String dir) {
        var name = file.getObjectKey();
        return MetaRealtimeEventPublication.exact(row, file, dir + name.substring(name.lastIndexOf('/') + 1));
    }

    private static SecurityException denied() {
        return new SecurityException("The event history differs from the admitted Dataset selection");
    }
}
