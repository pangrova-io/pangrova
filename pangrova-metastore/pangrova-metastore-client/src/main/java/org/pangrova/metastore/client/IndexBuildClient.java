package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** A new attempt operation is sent once. Lost replies resolve only the original receipt. */
@Internal
public final class IndexBuildClient {
    public enum Action {
        ACQUIRE(1), HEARTBEAT(2), RELEASE(3), INSPECT(4);

        private final int code;

        Action(int code) {
            this.code = code;
        }
    }

    public record Result(boolean accepted, Optional<Instant> heartbeat, long revision) {}

    private final Channel channel;
    private final ReadRoute route;
    private final ByteString certificate;

    IndexBuildClient(Channel channel, MetaRoute route, ByteString certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = Objects.requireNonNull(certificate);
        SourceAuthorityChecks.requireNonzeroDigest(certificate.toByteArray(), "Coordinator certificate");
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw invalid("Invalid index build source route");
        }
    }

    public Result apply(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, String owner,
            Action action, Instant deadline, MetaCallDeadline budget) {
        return mutate(enrollment, index, generation, owner, action.code, new byte[0], deadline, budget);
    }

    /** Reserve the original destination, never a retry or a replacement writer's output. */
    public Result reserve(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, UUID attempt,
            long sequence, String data, String path, Instant deadline, MetaCallDeadline budget) {
        if (sequence < 0 || sequence >= 2048) throw invalid("Invalid scalar artifact sequence");
        var payload = encode(out -> {
            text(out, data, 8192);
            text(out, path, 8192);
            out.writeLong(sequence);
        });
        return mutate(enrollment, index, generation, attempt.toString(), 5, payload, deadline, budget);
    }

    /** Seal only the same reserved write after its actual output stream closed successfully. */
    public Result seal(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, UUID attempt,
            IndexPublication.Mapping mapping, Instant deadline, MetaCallDeadline budget) {
        return mutate(
                enrollment,
                index,
                generation,
                attempt.toString(),
                mapping.original().isPresent() ? 13 : 6,
                encode(mapping::append),
                deadline,
                budget);
    }

    public Result startObject(
            CurrentCoordinatorEnrollment enrollment,
            UUID index,
            int generation,
            UUID attempt,
            IndexObjectWrite.Slot slot,
            IndexObjectWrite.Route route,
            org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget target,
            Instant deadline,
            MetaCallDeadline budget) {
        if (!target.target().matchesUri(java.net.URI.create(slot.path())))
            throw invalid("Wrong scalar object target");
        return mutate(
                enrollment,
                index,
                generation,
                attempt.toString(),
                11,
                encode(
                        out -> {
                            slot.append(out);
                            route.append(out);
                            out.write(
                                    ImmutableRootRefCodec.encodeTarget(
                                            target, IndexObjectWrite.MAX_BYTES));
                        }),
                deadline,
                budget);
    }

    public Result acknowledgeObject(
            CurrentCoordinatorEnrollment enrollment,
            UUID index,
            int generation,
            UUID attempt,
            IndexObjectWrite.Slot slot,
            org.pangrova.metastore.api.ImmutableRootRef.ObjectRef original,
            Instant deadline,
            MetaCallDeadline budget) {
        if (!original.revision().matchesLocation(slot.path(), original.revision().sizeBytes())
                || original.revision().sizeBytes() > IndexObjectWrite.MAX_BYTES)
            throw invalid("Wrong scalar object ACK");
        return mutate(
                enrollment,
                index,
                generation,
                attempt.toString(),
                12,
                encode(
                        out -> {
                            slot.append(out);
                            ImmutableRootRefCodec.writeObject(out, original);
                        }),
                deadline,
                budget);
    }

    public Result startReference(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, UUID attempt,
            IndexSnapshotReference draft, Instant deadline, MetaCallDeadline budget) {
        return mutate(enrollment,index,generation,attempt.toString(),15,encode(draft::append),deadline,budget);
    }

    /** Only the original provider's immutable version returned by the actual create-only write is acknowledged. */
    public Result acknowledgeReference(CurrentCoordinatorEnrollment enrollment,UUID index,int generation,UUID attempt,
            IndexSnapshotReference draft,long startedAt,org.pangrova.metastore.api.ImmutableRootRef.ObjectRef observed,
            Instant deadline,MetaCallDeadline budget) {
        if(startedAt<=0 || !draft.target().target().matchesUri(java.net.URI.create(draft.targetUri()))
                || !observed.revision().matchesLocation(draft.targetUri(),draft.target().target().sizeBytes())
                || !observed.contentSha256().equals(draft.target().contentSha256())
                || !observed.revision().scopeSha256().equals(draft.target().target().scopeSha256()))
            throw invalid("Provider acknowledgement differs from the original index reference START");
        return mutate(enrollment,index,generation,attempt.toString(),16,encode(out->{
            out.writeBoolean(draft.attach());out.write(SourceCatalogIntentCodec.digestBytes(draft.sha256()));
            out.writeLong(startedAt);ImmutableRootRefCodec.writeObject(out,observed);
        }),deadline,budget);
    }

    public Result reservePin(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, UUID attempt,
            String logical, String physical, IndexAuthorityClient.Directory directory, Instant deadline,
            MetaCallDeadline budget) {
        var bytes = encode(out -> {
            out.write(SourceCatalogIntentCodec.digestBytes(logical));
            out.write(SourceCatalogIntentCodec.digestBytes(physical));
            out.writeLong(directory.scope().authorizationRevision());
            out.writeLong(directory.scope().catalogRevision());
            out.writeLong(directory.revision());
        });
        return mutate(enrollment, index, generation, attempt.toString(), 7, bytes, deadline, budget);
    }

    public Result confirmPin(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, UUID attempt,
            Instant deadline, MetaCallDeadline budget) {
        return mutate(enrollment, index, generation, attempt.toString(), 8, new byte[0], deadline, budget);
    }

    /** The exact signed input roster is protected through the minimum independently verified provider horizon. */
    public Result confirmCoveredPin(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, UUID attempt,
            String signedRoster, Instant through, Instant deadline, MetaCallDeadline budget) {
        if (through.isBefore(deadline)) throw invalid("Insufficient original source coverage");
        var proof = encode(out -> {
            out.write(SourceCatalogIntentCodec.digestBytes(signedRoster));
            out.writeLong(through.getEpochSecond());
            out.writeInt(through.getNano());
        });
        return mutate(enrollment, index, generation, attempt.toString(), 10, proof, deadline, budget);
    }

    public Result drainPin(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, UUID attempt,
            Instant deadline, MetaCallDeadline budget) {
        return mutate(enrollment, index, generation, attempt.toString(), 9, new byte[0], deadline, budget);
    }

    /** Issue the exact successor of a retained declaration, under a fresh table maintenance term. */
    public record CommittedWork(Result status, ByteString original) {}
    public CommittedWork reconcileCommit(CurrentCoordinatorEnrollment enrollment, UUID index, int generation,
            UUID leaseAttempt, long leaseEpoch, long originalRevision, String proposal,
            Instant deadline, MetaCallDeadline budget) {
        if (leaseEpoch <= 0 || originalRevision <= 0 || leaseAttempt.equals(new UUID(0,0)))
            throw invalid("Invalid committed scalar work or maintenance term");
        var value = mutateOriginal(enrollment, index, generation, leaseAttempt.toString(), 14, encode(out -> {
            out.writeLong(originalRevision);
            out.write(SourceCatalogIntentCodec.digestBytes(proposal));
            out.writeLong(leaseAttempt.getMostSignificantBits());
            out.writeLong(leaseAttempt.getLeastSignificantBits());
            out.writeLong(leaseEpoch);
        }), deadline, budget);
        return new CommittedWork(value.status(),value.original());
    }

    /** Every operation re-admits the original DROP, current term/ACL and signed deployment in Raft. */
    public Result startNativeRetirement(CurrentCoordinatorEnrollment h,NativeIndexRetirement.Selection s,
            NativeIndexRetirementDelegate delegate,NativeIndexRetirement.Slot slot,Instant deadline,MetaCallDeadline workflow) {
        if(slot.witnessed()!=0)throw invalid("Native output has already been witnessed");
        return retire(h,s,delegate,18,out->appendOriginalSlot(out,slot),deadline,workflow);
    }
    public Result witnessNativeRetirement(CurrentCoordinatorEnrollment h,NativeIndexRetirement.Selection s,
            NativeIndexRetirementDelegate delegate,NativeIndexRetirement.Slot slot,org.pangrova.common.file.ExactObjectReclaimEvidence actual,
            Instant deadline,MetaCallDeadline workflow){
        if(slot.started()<=s.dropRevision()||slot.witnessed()!=0||!slot.object().hasExactRevision()
                ||!org.pangrova.protocol.storage.ObjectRevisionCodec.decode(slot.object().getExactRevision()).equals(actual.revision())
                ||!slot.object().getChecksum().getDigest().equals(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(actual.checksumSha256()))))
            throw invalid("Absence evidence does not identify the exact started Native revision");
        return retire(h,s,delegate,19,out->{appendOriginalSlot(out,slot);out.writeLong(slot.started());
            out.writeByte(switch(actual.observation()){case AFTER_DELETE_REQUEST->1;case ALREADY_ABSENT->2;});
            out.writeByte(switch(actual.absenceReason()){case NO_SUCH_KEY->1;case NO_SUCH_VERSION->2;});},deadline,workflow);
    }
    public Result sealNativeRetirement(CurrentCoordinatorEnrollment h,NativeIndexRetirement.Selection s,
            NativeIndexRetirementDelegate delegate,Instant deadline,MetaCallDeadline workflow){
        return retire(h,s,delegate,20,out->{},deadline,workflow);
    }
    private static void appendOriginalSlot(java.io.DataOutputStream out,NativeIndexRetirement.Slot slot)throws java.io.IOException{
        int n=slot.object().getOrdinal();
        if(n<0||n>=3||!org.pangrova.common.crypto.Sha256Digests.sha256Hex(slot.object().toByteArray()).equals(slot.originalSha256()))
            throw invalid("Wrong original Native output");
        out.writeByte(n);out.write(SourceCatalogIntentCodec.digestBytes(slot.originalSha256()));
    }
    private Result retire(CurrentCoordinatorEnrollment h,NativeIndexRetirement.Selection s,NativeIndexRetirementDelegate delegate,
            int opcode,SourceCatalogIntentCodec.Writer op,Instant end,MetaCallDeadline workflow){
        delegate.require(route,h,s.tenant(),end);
        var body=encode(out->{SourceCatalogIntentCodec.frame(out,s.encode(h).toByteArray());delegate.append(out);op.write(out);});
        return mutate(h,s.index(),s.generation(),s.attempt().toString(),opcode,body,end,workflow);
    }

    private Result mutate(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, String owner,
            int action, byte[] payload, Instant deadline, MetaCallDeadline budget) {
        return mutateOriginal(enrollment,index,generation,owner,action,payload,deadline,budget).status();
    }

    private byte[] body(CurrentCoordinatorEnrollment enrollment,UUID index,int generation,String owner,int action,byte[] payload){
        if (!enrollment.hasIdentity() || !enrollment.getCertificateSha256().equals(certificate)
                || enrollment.getEnrollmentRevision() <= 0 || generation < 0 || index.equals(new UUID(0, 0))) {
            throw invalid("Invalid index build authority");
        }
        var nonce = UUID.randomUUID();
        return encode(out -> {
            out.writeLong(index.getMostSignificantBits());
            out.writeLong(index.getLeastSignificantBits());
            out.writeInt(generation);
            text(out, enrollment.getIdentity().getCoordinatorId(), 512);
            text(out, enrollment.getIdentity().getIncarnation(), 256);
            out.write(certificate.toByteArray());
            out.writeLong(enrollment.getEnrollmentRevision());
            text(out, owner, 512);
            out.writeByte(action);
            out.writeLong(nonce.getMostSignificantBits());
            out.writeLong(nonce.getLeastSignificantBits());
            out.write(payload);
        });
    }
    private static byte[] proof(IndexCommitWork.Table table,UUID attempt,long epoch){
        if(epoch<=0||attempt.equals(new UUID(0,0)))throw invalid("Missing original commit term");
        return encode(out->{out.writeLong(table.revision());out.write(SourceCatalogIntentCodec.digestBytes(table.proposal()));
            out.writeLong(attempt.getMostSignificantBits());out.writeLong(attempt.getLeastSignificantBits());out.writeLong(epoch);});
    }
    public ByteString textCommitSelection(CurrentCoordinatorEnrollment enrollment,IndexCommitWork.Table table,IndexCommitWork.Index index,UUID attempt,long epoch){
        if(!table.indices().contains(index))throw invalid("Index not in original commit");
        return ByteString.copyFrom(encode(out->{out.writeByte(0xff);out.write(ascii("TCH1"));out.writeLong(table.id().getMostSignificantBits());out.writeLong(table.id().getLeastSignificantBits());
            out.write(body(enrollment,index.id(),index.generation(),attempt.toString(),14,proof(table,attempt,epoch)));}));
    }
    public Result launchCommittedText(CurrentCoordinatorEnrollment enrollment,IndexCommitWork.Table table,IndexCommitWork.Index previous,UUID attempt,long epoch,
            IndexCommitWork.TextHolder scoped,IndexAuthorityClient.NativeLaunch launch,Instant end,MetaCallDeadline workflow){
        if(!table.indices().contains(previous)||!table.id().equals(scoped.holder().tableId())||!previous.id().equals(scoped.holder().indexId())||
                Math.incrementExact(previous.generation())!=scoped.holder().generation()||!scoped.roster().equals(launch.signedRosterSha256()))throw invalid("Foreign full corpus launch");
        return mutate(enrollment,previous.id(),previous.generation(),attempt.toString(),21,encode(out->{
            out.writeLong(table.id().getMostSignificantBits());out.writeLong(table.id().getLeastSignificantBits());out.write(proof(table,attempt,epoch));
            out.write(SourceCatalogIntentCodec.digestBytes(scoped.attempt()));out.write(SourceCatalogIntentCodec.digestBytes(launch.signedRosterSha256()));
            out.writeLong(launch.protectedThrough().getEpochSecond());out.writeInt(launch.protectedThrough().getNano());out.write(launch.original().canonical());}),end,workflow);
    }

    private CommittedWork mutateOriginal(CurrentCoordinatorEnrollment enrollment, UUID index, int generation, String owner,
            int action, byte[] payload, Instant deadline, MetaCallDeadline budget) {
        var body=body(enrollment,index,generation,owner,action,payload);
        return submitOriginal(action, body, deadline, budget);
    }

    /** Only the separate enrolled observer may return this action after independently decoding both immutable objects. */
    public Result verifyReference(CurrentCoordinatorEnrollment enrollment,IndexReferenceObservation original,Instant deadline,MetaCallDeadline budget){
        if(!enrollment.hasIdentity()||!enrollment.getCertificateSha256().equals(certificate)
                ||enrollment.getEnrollmentRevision()!=original.observer().enrollment()
                ||!certificate.equals(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(original.observer().certificate()))))
            throw invalid("Unqualified index reference observer");
        return submitOriginal(17,original.witness(UUID.randomUUID()),deadline,budget).status();
    }

    private CommittedWork submitOriginal(int action, byte[] body, Instant deadline, MetaCallDeadline budget){
        var operation = ByteString.copyFrom(hash(ascii("PANGROVA-INDEX-BUILD-V1\0"), body));
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_INDEX_BUILD_VALUE, operation, body, deadline);
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                .setIndexBuild(command.envelope()).build();
        var receipt = SourceMutation.submit(channel, request, deadline, budget, 64 * 1024);
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var result = receipt.getIndexBuild();
        if (!operation.equals(result.getOperationSha256())
                || result.hasHeartbeat() != (result.getAccepted() && action != Action.RELEASE.code && action != 14 && (action < 18 || action > 21))) {
            throw invalid("Index build receipt differs from the original operation");
        }
        return new CommittedWork(new Result(result.getAccepted(), result.hasHeartbeat()
                ? Optional.of(MetaWireCodec.decodeInstant(result.getHeartbeat())) : Optional.empty(), receipt.getAppliedRevision()), ByteString.copyFrom(body));
    }

    /** The expected claim revision is the receipt of this holder's last acquire or heartbeat. */
    public long publish(CurrentCoordinatorEnrollment enrollment, String attempt, long claimRevision,
            IndexAuthorityClient.Directory directory, IndexPublication.Content selected,
            Instant deadline, MetaCallDeadline budget) {
        var row = directory.rows().stream().filter(r -> r.id().equals(selected.id())).findFirst().orElseThrow();
        if (!enrollment.hasIdentity() || !enrollment.getCertificateSha256().equals(certificate)
                || enrollment.getEnrollmentRevision() <= 0 || !directory.expires().isAfter(Instant.now())
                || claimRevision <= 0 || directory.revision() <= 0 || row.generation() != selected.generation()
                || row.definition().type() != selected.kind() || !row.definition().snapshot().equals(selected.snapshot())) {
            throw invalid("Index publication differs from the authorized declaration");
        }
        var bytes = encode(out -> {
            selected.identity(out);
            text(out, enrollment.getIdentity().getCoordinatorId(), 512);
            text(out, enrollment.getIdentity().getIncarnation(), 256);
            out.write(certificate.toByteArray());
            out.writeLong(enrollment.getEnrollmentRevision());
            text(out, attempt, 512);
            out.writeLong(claimRevision);
            out.writeLong(directory.scope().authorizationRevision());
            out.writeLong(directory.scope().catalogRevision());
            out.writeLong(directory.revision());
            out.writeLong(row.updated().getEpochSecond());
            out.writeInt(row.updated().getNano());
            selected.append(out);
        });
        var operation = ByteString.copyFrom(hash(ascii("PANGROVA-META-INDEX-PUBLICATION-V1\0"), bytes));
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_INDEX_PUBLICATION_VALUE, operation, bytes, deadline);
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                .setIndexPublication(command.envelope()).build();
        var receipt = SourceMutation.submit(channel, request, deadline, budget, 64 * 1024);
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!operation.equals(receipt.getIndexPublicationSha256())) throw invalid("Wrong publication receipt");
        return receipt.getAppliedRevision();
    }
}
