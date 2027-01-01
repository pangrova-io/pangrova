package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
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
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.StreamDefinitionClient;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ReadPlanningLimits;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority;
import org.pangrova.protocol.meta.v1.LanceClosedDataFile;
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
        implements RealtimeEventHistoryAuthority, RealtimeMergeAuthority.Provider {
    private static final Duration RPC_BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;
    private final Optional<java.nio.file.Path> plugins;
    private final MetaRealtimeMerge.Dispatches dispatches;

    MetaEventSourceCatalog(CatalogDescriptor descriptor, MetaNativeDatasetAuthorities.EligibleReads eligible,
            MetaStageFileAuthority files, CoordinatorMetaRuntime runtime, MetaRealtimeMerge.Dispatches dispatches,
            Optional<java.nio.file.Path> plugins) {
        super(descriptor, eligible, files);
        this.runtime = runtime;
        this.plugins = plugins;
        this.dispatches = dispatches;
    }

    @Override
    public RealtimeMergeAuthority realtimeMergeAuthority() {
        return new MetaRealtimeMerge(this, runtime, dispatches);
    }

    Call call(long deadlineMs) {
        var expiry = Instant.ofEpochMilli(deadlineMs);
        var workflow = MetaCallDeadline.start(expiry, RPC_BUDGET);
        return new Call(runtime.sourceActor(expiry), expiry, workflow);
    }

    record Selected(RealtimeEventMergeClient.Original original, String execution) {}

    Selected select(String queryId, String principal, RealtimeEventHistoryAuthority.Selection selection, Call call) {
        var base = selection.base();
        var table = selection.key().table();
        var tenant = base.tenant();
        var deployment = deployment();
        if (!deployment.equals(base.deployment()) || selection.dataset().isEmpty()
                || !base.datasetUri().startsWith("s3://")) throw denied();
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
            var scope = new StreamDefinitionClient.Scope(tenant, principal, authority.authorizationRevision());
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
            acl.requireLive();
            wf.requireLive();
            return new Selected(new RealtimeEventMergeClient.Original(owner,
                    accepted.record().accepted().acceptanceSha256(), authority.authorizationRevision(), principal,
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
        var held = retained(session, selection, limits);
        if (!held.stage().equals(frozen.original()) || held.head().getRows() != 0) throw denied();
        var base = selection.base();
        var original = new org.pangrova.connector.api.metadata.SourceTableState(selection.key(), base.tableId(),
                base.datasetUri(), base.generation(), 1, 0, 0, base.schemaSha256(), held.declaration().toByteArray());
        return MetaLanceCreation.installed(plugins, format ->
                format.realtimeSuccessor(deployment().catalog(), original, base, held.stage().rows()));
    }

    private RealtimeEventMergeClient.Held retained(ConnectorSession session, RealtimeEventHistoryAuthority.Selection selection,
            ReadPlanningLimits limits) {
        limits.requireCurrent();
        var query = session.getQueryAuthority().orElseThrow();
        var base = selection.base();
        if (query.isClosed() || !session.getCatalog().equals(Optional.of(deployment().catalog()))
                || !base.tenant().equals(session.getProperties().get("tenant_id"))) throw denied();
        var call = call(limits.deadlineEpochMs());
        var selected = select(query.queryId(), session.getUser(), selection, call);
        var held = runtime.streamDefinitions().eventPublications().merges().read(call, selected.original());
        var row = held.head();
        var hex = HexFormat.of();
        if (!held.executionId().equals(selected.execution()) || !row.getTableId().equals(base.tableId())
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
        var held = retained(session, selection, limits);
        var base = selection.base();
        var row = held.head();
        var manifest = MetaRealtimeEventPublication.exact(row, row.getManifest(), base.manifestRelativePath());
        var transaction = member(row, row.getTransaction(), "_transactions/");
        List<ExactReceipt> data = row.hasMergedData() ? List.of(member(row, row.getMergedData(), "data/")) : List.of();
        if (!after.isEmpty() && !after.equals(held.stage().stageSha256())) throw denied();
        var page = new RealtimeEventHistoryAuthority.Page(selection.commitFingerprint(), SourceRetentionIdentity.from(base), selection.source(),
                selection.stream(), selection.checkpoint(), after.isEmpty() ? List.of(held.stage()) : List.of(),
                "", transaction, data);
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
