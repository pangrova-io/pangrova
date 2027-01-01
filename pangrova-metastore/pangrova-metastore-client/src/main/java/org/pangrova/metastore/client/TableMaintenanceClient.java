package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadTableMaintenanceRequest;
import org.pangrova.protocol.meta.v1.ReadTableMaintenanceResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** Exact table maintenance point reads, bounded recovery discovery and conditional publication. */
@Internal
public final class TableMaintenanceClient {
    private static final int MAX_FRAME = 128 * 1024;
    private static final UUID NIL = new UUID(0, 0);
    private static final byte[] DOMAIN = ascii("PANGROVA-META-TABLE-MAINTENANCE-V17\0");
    private static final MethodDescriptor<ReadTableMaintenanceRequest, ReadTableMaintenanceResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadTableMaintenanceMethod(),
                    ReadTableMaintenanceResponse.parser(), MAX_FRAME);
    private final Channel channel;
    private final ReadRoute route;
    private final ByteString certificate;

    TableMaintenanceClient(Channel channel, MetaRoute route, ByteString certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = Objects.requireNonNull(certificate);
        SourceAuthorityChecks.requireNonzeroDigest(certificate.toByteArray(), "Coordinator certificate");
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Invalid maintenance source route");
        }
    }

    public Optional<ByteString> run(UUID id, Instant deadline, MetaCallDeadline workflow) {
        return read(ReadTableMaintenanceRequest.newBuilder().setRunId(id(id)), deadline, workflow);
    }

    public Optional<ByteString> workerStatus(UUID run, Instant deadline, MetaCallDeadline workflow) {
        return read(ReadTableMaintenanceRequest.newBuilder().setWorkerRunId(id(run)), deadline, workflow);
    }

    public Optional<ByteString> policy(UUID table, Instant deadline, MetaCallDeadline workflow) {
        return read(ReadTableMaintenanceRequest.newBuilder().setPolicyTableId(id(table)), deadline, workflow);
    }

    public Optional<ByteString> summary(UUID table, Instant deadline, MetaCallDeadline workflow) {
        return read(ReadTableMaintenanceRequest.newBuilder().setSummaryTableId(id(table)), deadline, workflow);
    }

    public ByteString expired(Optional<UUID> after, int limit, Instant deadline, MetaCallDeadline workflow) {
        if (limit < 1 || limit > 64) throw new IllegalArgumentException("Invalid maintenance discovery limit");
        return read(ReadTableMaintenanceRequest.newBuilder().setAfterRunId(after.map(TableMaintenanceClient::id)
                .orElse(ByteString.EMPTY)).setLimit(limit), deadline, workflow).orElseThrow();
    }

    public IndexCommitWork.Page indexCommits(Optional<UUID> after, int limit, Instant deadline, MetaCallDeadline workflow) {
        if (limit < 1 || limit > 8) throw invalid("Invalid committed index discovery limit");
        var raw=read(ReadTableMaintenanceRequest.newBuilder().setAfterIndexCommit(after.map(TableMaintenanceClient::id)
                .orElse(ByteString.EMPTY)).setLimit(limit),deadline,workflow).orElseThrow();
        return IndexCommitWork.page(raw,after,limit);
    }

    public Optional<IndexCommitWork.TextHolder> textCommitHolder(IndexCommitWork.Table table,IndexCommitWork.Index index,ByteString original,Instant end,MetaCallDeadline workflow){
        if(!table.indices().contains(index)||original.isEmpty()||original.size()>4096)throw invalid("Invalid original text holder");
        return read(ReadTableMaintenanceRequest.newBuilder().setIndexCommitHolder(original),end,workflow).map(v->IndexCommitWork.text(v,table,index));
    }
    public Optional<IndexCommitWork.Holder> indexCommitHolder(IndexCommitWork.Table work, IndexCommitWork.Index index,
            IndexBuildClient.CommittedWork accepted, Instant deadline, MetaCallDeadline workflow) {
        if (!accepted.status().accepted() || !work.indices().contains(index)) return Optional.empty();
        return read(ReadTableMaintenanceRequest.newBuilder().setIndexCommitHolder(accepted.original()),deadline,workflow)
                .map(value -> IndexCommitWork.holder(value,work,index));
    }

    /** Select one actual Native report under its known DROP, current lease and ACL. No provider write authority. */
    public Optional<NativeIndexRetirement.Rank> nativeIndexRetirement(
            org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment holder, NativeIndexRetirement.Selection selection,
            Instant deadline, MetaCallDeadline workflow) {
        if (!holder.getCertificateSha256().equals(certificate)) throw invalid("Foreign index retirement holder");
        var raw = selection.encode(holder);
        return read(ReadTableMaintenanceRequest.newBuilder().setNativeIndexRetirement(raw),deadline,workflow)
                .map(body -> NativeIndexRetirement.rank(selection,body));
    }

    /** An enrolled tenant-specific role can locate one original DROP. This grants neither a table lease nor provider access. */
    public NativeRetirementDiscovery.Page nativeRetirementWork(org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment holder,
            NativeIndexRetirementDelegate actor,Optional<NativeRetirementDiscovery.Cursor> after,Instant deadline,MetaCallDeadline workflow){
        if(!holder.getCertificateSha256().equals(certificate))throw invalid("Foreign retirement discovery holder");
        actor.require(route,holder,actor.tenant(),deadline);
        var raw=NativeRetirementDiscovery.search(actor,after);
        return NativeRetirementDiscovery.page(after,read(ReadTableMaintenanceRequest.newBuilder().setNativeIndexRetirement(raw),deadline,workflow)
                .orElseThrow(()->invalid("No authenticated retirement discovery result")));
    }
    public Optional<NativeIndexRetirement.Rank> sealedNativeRetirement(org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment holder,
            IndexAuthorityClient.Scope scope,UUID table,UUID index,int generation,String original,String manifest,int rank,Instant end,MetaCallDeadline workflow){
        if(!holder.hasIdentity()||!holder.getCertificateSha256().equals(certificate)||holder.getEnrollmentRevision()<=0||generation<0||rank<0||rank>=4096)
            throw invalid("Invalid sealed Native audit subject");
        var q=encode(out->{out.writeByte(3);SourceCatalogIntentCodec.text(out,scope.tenant(),256);SourceCatalogIntentCodec.text(out,scope.principal(),1024);
            out.writeLong(scope.authorizationRevision());id(index).writeTo(out);out.writeInt(generation);id(table).writeTo(out);
            out.write(SourceCatalogIntentCodec.digestBytes(original));out.write(SourceCatalogIntentCodec.digestBytes(manifest));out.writeShort(rank);
            SourceCatalogIntentCodec.text(out,holder.getIdentity().getCoordinatorId(),512);SourceCatalogIntentCodec.text(out,holder.getIdentity().getIncarnation(),256);
            certificate.writeTo(out);out.writeLong(holder.getEnrollmentRevision());});
        return read(ReadTableMaintenanceRequest.newBuilder().setNativeIndexRetirement(ByteString.copyFrom(q)),end,workflow).map(value->{
            var result=NativeIndexRetirement.rank(scope.tenant(),index,generation,rank,original,manifest,0,value);
            if(!result.sealed()||result.slots().stream().anyMatch(s->s.witnessed()==0||s.recordedAt().isEmpty()))
                throw invalid("Native index has no complete sealed receipt");return result;});
    }
    private static ByteString id(UUID id) {
        if (NIL.equals(id)) throw new IllegalArgumentException("Invalid maintenance identity");
        return ByteString.copyFrom(java.nio.ByteBuffer.allocate(16)
                .putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).flip());
    }

    private Optional<ByteString> read(ReadTableMaintenanceRequest.Builder builder, Instant deadline,
            MetaCallDeadline workflow) {
        builder.setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        var request = builder.build();
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
            throw new IllegalStateException("Compaction page unavailable: " + reason);
        }
        var page = response.getObservation();
        if (!request.equals(page.getSelection()) || !page.hasApplied() || !page.hasObservedAt()
                || !page.hasObservationExpiresAt()) throw invalid("Invalid maintenance selection");
        var observed = ReadObservationChecks.requireReadCut(route, page.getSelection().getRoute(),
                page.getApplied(), page.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(
                observed, page.getObservationExpiresAt(), deadline, "Expired maintenance observation"));
        if (request.hasNativeIndexRetirement()) {
            if (page.hasOriginal()) throw invalid("Unexpected generic maintenance evidence");
            return page.hasNativeIndexRetirement() ? Optional.of(page.getNativeIndexRetirement()) : Optional.empty();
        }
        if (page.hasNativeIndexRetirement()) throw invalid("Unexpected Native index retirement evidence");
        return page.hasOriginal() ? Optional.of(page.getOriginal()) : Optional.empty();
    }

    /** No physical grant: succeeds only when the active run's complete original history is protected. */
    public void requireProtectedBlob(org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment actor,
            LanceDeclarationClient.Name name, UUID run, Instant deadline, MetaCallDeadline workflow) {
        var action = encode(out -> {
            out.writeByte(6);
            out.writeLong(run.getMostSignificantBits()); out.writeLong(run.getLeastSignificantBits());
            for (String part : java.util.List.of(name.tenant(), name.catalog(), name.schema(), name.table(),
                    name.catalogIncarnation())) SourceCatalogIntentCodec.text(out, part, 1024);
            out.writeLong(name.catalogRevision()); out.writeLong(name.authorizationRevision());
        });
        commit(actor, action, deadline, workflow);
    }

    /** Only a definitive conflicting admission can be deferred to the original Worker drain path. */
    public boolean recoverUnissued(org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment actor, byte[] action,
            Instant deadline, MetaCallDeadline workflow) {
        if (action.length == 0 || action[0] != 5) throw invalid("Expected a fenced maintenance recovery");
        try {
            commit(actor, action, deadline, workflow);
            return true;
        } catch (SourceMutation.Declined denied) {
            if (denied.reason() == org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.CONFLICT) {
                return false;
            }
            throw denied;
        }
    }

    public void commit(org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment actor, byte[] action,
            Instant deadline, MetaCallDeadline workflow) {
        if (!actor.getCertificateSha256().equals(certificate) || actor.getEnrollmentRevision() <= 0
                || !actor.hasIdentity() || action.length == 0 || action.length > MAX_FRAME) {
            throw invalid("Invalid table maintenance enrollment");
        }
        byte[] body = encode(out -> {
            out.write(certificate.toByteArray());
            out.writeLong(actor.getEnrollmentRevision());
            SourceCatalogIntentCodec.text(out, actor.getIdentity().getCoordinatorId(), 1024);
            SourceCatalogIntentCodec.text(out, actor.getIdentity().getIncarnation(), 1024);
            out.write(action);
        });
        var operation = ByteString.copyFrom(hash(DOMAIN, body));
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_TABLE_MAINTENANCE_VALUE, operation, body, deadline);
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                .setTableMaintenance(command.envelope()).build();
        var receipt = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!receipt.getTableMaintenanceSha256().equals(operation)) {
            throw invalid("Maintenance receipt differs from original intent");
        }
    }
}
