package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.RealtimeEventPostingClient;
import org.pangrova.metastore.client.RealtimeEventPostingClient.Call;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts.PublicationStage;
import org.pangrova.protocol.meta.v1.LanceClosedDataFile;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationRequest;
import org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation;
import org.pangrova.protocol.meta.v1.RealtimePublicationStage;
import org.pangrova.protocol.v2.LanceRealtimeEventPublishRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

/** Publication joins a durable CDC redo to its own drained dispatch and exact Native receipts. */
final class MetaRealtimeEventPublication implements RealtimeEventPublicationAuthority {
    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final HexFormat HEX = HexFormat.of();
    private final CoordinatorMetaRuntime runtime;
    private final Supplier<OptionalLong> maintenance;

    MetaRealtimeEventPublication(CoordinatorMetaRuntime runtime, Supplier<OptionalLong> maintenance) {
        this.runtime = runtime;
        this.maintenance = maintenance;
    }

    private static MetaWriteJournal.Selected original(Claim claim) {
        if (!(claim.context().publication() instanceof MetaWriteJournal.Selected retained)) {
            throw new SecurityException("No authenticated event write proposal");
        }
        return retained;
    }

    @Override
    public void begin(Claim claim) {
        original(claim).beginEvents(claim.context());
    }

    @Override
    public void commit(Claim claim) {
        var journal = original(claim);
        journal.eventRedo(claim.context());
        var call = call(claim.owner().expiresAt());
        var row = selected(call, claim);
        seal(row, claim);
        runtime.streamDefinitions().eventPostings().commit(call, row, journal.permit(),
                journal.stream().orElseThrow(),
                proposal -> journal.eventCandidate(proposal, call.deadline(), call.workflow()),
                () -> journal.committedEvent(call.deadline(), call.workflow()));
        journal.confirm();
    }

    private Call call(Instant expiry) {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        if (expiry.isBefore(end)) end = expiry;
        var workflow = MetaCallDeadline.start(end, LIMIT);
        return new Call(runtime.sourceActor(end), end, workflow);
    }

    private RealtimeEventPublicationObservation read(Call call, Observation selection, Optional<Claim> claim) {
        var base = selection.base();
        var authorization = selection.authorization();
        var scope = DeferredAuthorizationScopeCodec.decode(authorization.authorizationScope());
        var table = authorization.declaration().table();
        if (!DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope).equals(authorization)
                || authorization.declaration().hasGeneratedColumns()
                || scope.permissions().size() != 1 || scope.permissions().get(0).privilege() != Privilege.INSERT
                || !scope.permissions().get(0).table().equals(table) || scope.originalRealtimeCreate().isPresent()
                || !base.deployment().catalog().equals(table.catalog()) || !base.datasetUri().startsWith("s3://")) {
            throw new SecurityException("Original event publication requires the exact INSERT declaration");
        }
        var request = ReadRealtimeEventPublicationRequest.newBuilder()
                .setPrincipal(selection.principal()).setTenant(base.tenant())
                .setCatalog(table.catalog()).setSchema(table.schema()).setTable(table.table())
                .setTableId(base.tableId()).setCatalogRevision(base.deployment().revision())
                .setCatalogIncarnation(base.deployment().incarnation())
                .setMembership(ByteString.copyFrom(HEX.parseHex(base.membershipId())))
                .setManifestSha256(ByteString.copyFrom(base.manifestSha256()));
        claim.ifPresent(original -> request.setClaim(ReadRealtimeEventPublicationRequest.Claim.newBuilder()
                .setExecutionId(original.owner().executionId())
                .setCommitFingerprint(ByteString.copyFrom(HEX.parseHex(original.context().commitFingerprint())))));
        var row = runtime.streamDefinitions().eventPostings().read(call, request.build());
        if (!base.datasetUri().equals(row.getUri()) || base.generation() != row.getGeneration()
                || !row.getSchemaSha256().equals(ByteString.copyFrom(base.schemaSha256()))
                || !row.getScopeSha256().equals(ByteString.copyFrom(HEX.parseHex(base.exactRevisionScopeSha256())))
                || base.version() != (row.hasMergedData() ? 3 : 2)
                || base.manifestSize() != row.getManifest().getSizeBytes()
                || !request.getManifestSha256().equals(row.getManifest().getSha256())) {
            throw new SecurityException("The original physical event head has changed");
        }
        exact(row, row.getManifest(), base.manifestRelativePath());
        runtime.requireLive();
        return row;
    }

    /** One event publication has one physical identity for CDC, retained reads and merge. */
    static AcceptedSourceSnapshot accepted(CatalogDescriptor descriptor, String tenant,
            RealtimeEventPublicationObservation row) {
        var scope = HEX.formatHex(row.getScopeSha256().toByteArray());
        if (!row.getUri().startsWith("s3://") || row.getTableUuid().size() != 16
                || !OrdinaryPublicationStorage.declarationScope(descriptor, row.getUri()).equals(scope)
                || !row.hasManifest() || !row.hasTransaction() || row.getTransaction().getSha256().size() != 32) {
            throw new SecurityException("Foreign or incomplete event publication");
        }
        var membership = HEX.formatHex(row.getMembership().toByteArray());
        var base = new AcceptedSourceSnapshot(descriptor.sourceDeclaration().deployment(), tenant,
                row.getTableId(), row.getGeneration(), row.getUri(), row.hasMergedData() ? 3 : 2,
                "_pangrova/prepared/" + membership + ".manifest", row.getManifest().getSha256().toByteArray(),
                row.getSchemaSha256().toByteArray(), row.getManifest().getSizeBytes(), "V2", membership,
                descriptor.revision(), scope);
        exact(row, row.getManifest(), base.manifestRelativePath());
        var key = row.getTransaction().getObjectKey();
        exact(row, row.getTransaction(), "_transactions/" + key.substring(key.lastIndexOf('/') + 1));
        return base;
    }

    static ExactReceipt exact(RealtimeEventPublicationObservation row, LanceClosedDataFile file, String path) {
        var version = new ExactObjectRevision(StorageType.S3, HEX.formatHex(row.getScopeSha256().toByteArray()),
                file.getObjectKey(), file.getVersionId(), file.getSizeBytes());
        var uri = row.getUri() + "/" + path;
        if (!version.matchesLocation(uri, file.getSizeBytes())) throw new SecurityException("Foreign event object");
        return new ExactReceipt(uri, version, HEX.formatHex(file.getSha256().toByteArray()));
    }

    @Override
    public Optional<MergedBase> requireObservation(Observation original) {
        var row = read(call(Instant.MAX), original, Optional.empty());
        if (!row.hasMergedData()) return Optional.empty();
        var name = row.getMergedData().getObjectKey();
        var data = exact(row, row.getMergedData(), "data/" + name.substring(name.lastIndexOf('/') + 1));
        var manifest = exact(row, row.getManifest(), original.base().manifestRelativePath());
        return Optional.of(new MergedBase(manifest, data));
    }

    private RealtimeEventPublicationObservation selected(Call call, Claim original) {
        var context = original.context();
        var row = read(call, new Observation(original.allocation().acceptedBase(), context.principal(),
                context.authorizationReceipt()), Optional.of(original));
        var fence = context.cdcSource().fence().orElseThrow();
        var anchor = original.owner();
        if (!row.getStore().equals(original.allocation().eventStoreIncarnation())
                || !row.getAllocation().equals(original.allocation().writeId().toString())
                || row.getTerm() != fence.maintenanceTerm() || row.getTerm() != maintenance.get().orElseThrow()
                || !anchor.ownerId().equals(call.actor().coordinatorId())
                || !anchor.ownerIncarnation().equals(call.actor().coordinatorIncarnation())) {
            throw new SecurityException("The event stream or publishing owner changed");
        }
        return row;
    }

    private static TaskAdmissionSealRequest seal(RealtimeEventPublicationObservation row, Claim claim) {
        try {
            var seal = TaskAdmissionSealRequest.parseFrom(row.getSeal());
            var owner = seal.getAttempt().getExecutionOwner();
            var grant = claim.owner();
            if (!seal.toByteString().equals(row.getSeal())
                    || !grant.executionId().equals(seal.getAttempt().getQueryOrJobId())
                    || !owner.getOwnerId().equals(grant.ownerId())
                    || !owner.getOwnerIncarnation().equals(grant.ownerIncarnation())
                    || owner.getFencingToken() != grant.fencingToken()) {
                throw new SecurityException("Foreign event assignment");
            }
            return seal;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Invalid original event assignment", malformed);
        }
    }

    @Override
    public List<VerifiedStage> requireVerifiedStages(Claim claim) {
        var entry = original(claim).eventRedo(claim.context());
        var context = claim.context();
        if (entry.state() != WriteCommitState.PENDING || !entry.commitFingerprint().equals(context.commitFingerprint())
                || !entry.tenantId().equals(context.tenantId()) || !entry.principal().equals(context.principal())
                || !entry.authorizationReceipt().equals(context.authorizationReceipt())
                || !entry.cdcSource().equals(context.cdcSource())
                || !Arrays.equals(entry.writeOutputBinding(), context.writeOutputBinding())) {
            throw new SecurityException("Different event redo");
        }
        var row = selected(call(claim.owner().expiresAt()), claim);
        var seal = seal(row, claim);
        var slots = new HashMap<ByteString, RealtimePublicationStage>();
        for (var stage : row.getStagesList()) {
            if (!stage.getPendingRequestSha256().isEmpty()
                    || slots.putIfAbsent(stage.getTemplateSha256(), stage) != null) {
                throw new IllegalStateException("Unconfirmed or duplicate event publication");
            }
        }
        var stages = entry.fragments().stream().map(RealtimeEventStageReceipts::publication).toList();
        RealtimeEventStageReceipts.requireCompletePublication(stages,
                context.cdcSource().eventTimeEvidence().orElseThrow());
        var result = new ArrayList<VerifiedStage>();
        for (var stage : stages) {
            if (!seal.getAttempt().equals(stage.wire().getAttempt())
                    || !seal.getCanonicalRequestChecksum().getDigest().equals(stage.wire().getCanonicalRequestSha256())
                    || !row.getAllocation().equals(stage.wire().getAllocationId())) {
                throw new SecurityException("Foreign event fragment");
            }
            Optional<TerminalReceipt> receipt = Optional.empty();
            if (stage.empty()) {
                if (stages.size() != 1) throw new SecurityException("Ambiguous empty event result");
            } else {
                var slot = slots.remove(RealtimeEventPostingClient.template(row, stage));
                if (slot == null || !slot.getVersionId().equals(stage.revision().versionId())) {
                    throw new SecurityException("Foreign event stage version");
                }
                if (slot.hasTerminal()) receipt = Optional.of(terminal(claim, stage, slot.getTerminal()));
            }
            result.add(new VerifiedStage(stage, row.getMaximumBytes(), receipt));
        }
        if (!slots.isEmpty() || result.isEmpty()) throw new SecurityException("Incomplete event publication roster");
        return List.copyOf(result);
    }

    private static TerminalReceipt terminal(Claim claim, PublicationStage stage, RealtimePublicationStage.Terminal row) {
        var owner = claim.owner();
        var nativeResult = new NativeObservation(owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(),
                row.getWorkerId(), row.getDomain(), row.getIncarnation(), HEX.formatHex(row.getRequestSha256().toByteArray()),
                row.getInserted());
        var receipt = new TerminalReceipt(claim.context().commitFingerprint(), stage.taskId(),
                HEX.formatHex(row.getStageSha256().toByteArray()), stage.original().contentSha256(),
                claim.allocation().eventStoreIncarnation(), stage.original().shardHex(),
                claim.allocation().acceptedBase().version(), row.getVersion(), row.getEpoch(),
                stage.original().rows(), nativeResult);
        receipt.requireStage(claim, stage);
        return receipt;
    }

    @Override
    public void enterPublication(Claim claim, LanceRealtimeEventPublishRequest request) {
        post(claim, request, Optional.empty());
    }

    @Override
    public void recordTerminal(Claim claim, LanceRealtimeEventPublishRequest request, TerminalReceipt terminal) {
        post(claim, request, Optional.of(terminal));
    }

    private void post(Claim claim, LanceRealtimeEventPublishRequest request, Optional<TerminalReceipt> terminal) {
        var stage = RealtimeEventStageReceipts.publication(request.getStage().toByteArray());
        terminal.ifPresent(receipt -> {
            receipt.requireStage(claim, stage);
            receipt.observation().requireOwner(claim.owner());
        });
        var expires = Instant.ofEpochMilli(request.getDeadlineEpochMs());
        var call = call(expires.isBefore(claim.owner().expiresAt()) ? expires : claim.owner().expiresAt());
        var row = selected(call, claim);
        runtime.streamDefinitions().eventPostings().post(call, row, stage, request, terminal);
    }
}
