package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.coordinator.metadata.LanceBlobExtentQualification;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient;
import org.pangrova.metastore.client.SourcePublicationIntentCodec;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.LanceBlobExtentInput;
import org.pangrova.protocol.catalog.LanceBlobStageControlCodec;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Optional;

/** The original elected GENESIS input, admitted versioned frame, single physical producer and distinct verifier. */
final class MetaBlobNativeStage {
    record Member(WorkerInfo live, SourcePublicationIntentCodec.StageWorker proof) {
        URI endpoint() {
            try { return new URI("http", null, live.host(), live.httpPort(), "/v1/native-dataset/control", null, null); }
            catch (URISyntaxException invalid) { throw new IllegalArgumentException("Invalid enrolled Worker endpoint", invalid); }
        }
    }
    record Prepared(MetaBlobNativeStage owner, LanceBlobStageInventory inventory) {}
    record Append(MetaBlobParent parent,java.util.function.Function<LanceBlobStageControlRequest,
            org.pangrova.protocol.v2.LanceBlobExtentSuccessorWitness> witness) {}
    final Optional<Append> append;
    final Optional<org.pangrova.protocol.v2.LanceBlobExtentSuccessorWitness> witness;
    final MetaBlobSourceElection.Allocated allocated;
    final SourcePublicationAuthorityClient authority;
    final NativeDatasetControlClient nativeControl;
    final Runnable live;
    final MetaCallDeadline workflow;
    final SourcePublicationReservation reservation;
    final Member producer;
    final Member verifier;
    final SourcePublicationIntentCodec.StageIssue issue;
    final LanceBlobStageInputRequest input;
    final LanceBlobStageControlRequest original;

    private MetaBlobNativeStage(MetaBlobSourceElection.Allocated allocated, SourcePublicationAuthorityClient authority,
            NativeDatasetControlClient control, Runnable live, MetaCallDeadline workflow, SourcePublicationReservation reserved,
            Member producer, Member verifier, SourcePublicationIntentCodec.StageIssue issue,
            LanceBlobStageInputRequest input, LanceBlobStageControlRequest original, Optional<Append> append) {
        this.append=append;this.witness=append.map(v->v.witness().apply(original));
        this.allocated=allocated; this.authority=authority; this.nativeControl=control; this.live=live; this.workflow=workflow;
        this.reservation=reserved; this.producer=producer; this.verifier=verifier; this.issue=issue; this.input=input; this.original=original;
    }

    static MetaBlobNativeStage from(MetaBlobSourceElection.Allocated elected, WriteCommitEntry entry, SourceTableState empty,
            String qualifiedTable, WorkerNativeDatasetControl.GenesisRole role, OrdinaryFileDeployment.Roster roster,
            CoordinatorMetaRuntime runtime, NativeDatasetControlClient client, Runnable requireLive,Optional<Append> append) {
        requireLive.run();
        var leader = elected.write();
        if (roster==null || leader.baseVersion()!=empty.version() || leader.baseHeadRevision()!=empty.revision()
                || (empty.version()>0)!=append.isPresent() || empty.revision()!=Math.addExact(empty.version(),1)
                || !entry.queryId().equals(leader.owner().anchor().executionId()) || elected.winners().isEmpty()) {
            throw new SecurityException("Not the original elected empty source");
        }
        var ordered=role.workers().stream().sorted(Comparator.comparingInt(WorkerInfo::inFlightTaskCount)
                .thenComparing(WorkerInfo::workerId)).toList();
        var originalWorker=ordered.stream().filter(w->elected.winners().stream().anyMatch(seal->
                seal.worker().equals(w.workerId()) && seal.request().getAttempt().getWorkerExecutionIdentity()
                        .equals(w.workerExecutionIdentity().toProto()))).findFirst().orElseThrow();
        var observer=ordered.stream().filter(w->!w.workerId().equals(originalWorker.workerId())
                && !w.workerExecutionIdentity().equals(originalWorker.workerExecutionIdentity())).findFirst().orElseThrow();
        var producer=select(originalWorker,elected,runtime,role,roster);
        var verifier=select(observer,elected,runtime,role,roster);
        if (producer.proof().certificateSha256().equals(verifier.proof().certificateSha256())) throw new SecurityException("Observer equals producer");
        String fp=leader.fingerprint();
        var reserved=new SourcePublicationReservation(empty,entry.queryId(),fp,"_pangrova/prepared/"+fp+".manifest",
                append.map(v->v.parent().reference()),leader.source().exactStorageScopeSha256(),SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var task=elected.winners().get(0).request();
        if (elected.winners().stream().anyMatch(v->v.request().getAttempt().getControlEpoch()!=runtime.executionAuthorityEpoch())) {
            throw new SecurityException("Stale original Worker epoch");
        }
        var binding=task.getExecutionOptions().getWrite().getOutputBinding().getLance();
        long bytes=Math.max(8L<<20,Math.min(256L<<20,Math.multiplyExact(2,binding.getOriginalInputAllocation().getMaximumTotalBytes())));
        long nanos=Math.multiplyExact(entry.timestampMs(),1_000_000);
        var txn=LanceBlobExtentQualification.transaction(reserved,nanos,originalWorker.workerExecutionIdentity());
        var grant=new LanceBlobStageEvidence.Expected(txn,nanos,bytes,8L<<20);
        var successor=append.map(v->v.parent().successor(binding.getCatalog()));
        var inputs=successor.isPresent()?LanceOriginalInputCohort.reopenExtentSuccessor(entry.tenantId(),entry.queryId(),
                qualifiedTable,entry.writeOutputBinding(),entry.fragments(),reserved,grant,successor.orElseThrow())
                :LanceOriginalInputCohort.reopen(entry.tenantId(),entry.queryId(),qualifiedTable,entry.writeOutputBinding(),entry.fragments(),reserved,grant);
        var wire=successor.isPresent()?inputs.request().wireRequest():
                LanceBlobExtentInput.creation(inputs.request(),LanceBlobExtentInput.genesis(entry.writeOutputBinding(),reserved)).request().wireRequest();
        if (wire.getRows()!=elected.rows() || wire.hasCreateReservation()==successor.isPresent()
                || wire.hasAppendBase()!=successor.isPresent() || successor.isPresent() && !wire.getAppendBase().equals(successor.orElseThrow().wire()))
            throw new SecurityException("Changed elected native source input");
        var digest=Sha256Digests.sha256Hex(wire.toByteArray());
        String invocation=Sha256Digests.sha256Hex("pangrova-original-native-genesis:"+fp+":"+digest).substring(0,32);
        var issue=new SourcePublicationIntentCodec.StageIssue(elected.allocationSha256(),role.release().acceptanceSha256(),digest,
                producer.proof(),invocation,txn,nanos,bytes,8L<<20);
        var stage=LanceBlobStageControlRequest.newBuilder().setCatalog(binding.getCatalog()).setSecurity(task.getSecurity())
                .setExecutionId(entry.queryId()).setExecutionOwner(task.getAttempt().getExecutionOwner())
                .setControlEpoch(task.getAttempt().getControlEpoch()).setDeadlineEpochMs(elected.deadline().toEpochMilli())
                .setInvocationId(invocation).setRequestSha256(hex(digest)).setPublicationIntentSha256(hex(fp))
                .setDatasetUri(empty.datasetUri()).setExactRevisionScopeSha256(hex(reserved.exactRevisionScopeSha256())).setClosureProfileValue(2).build();
        return new MetaBlobNativeStage(elected,runtime.sourcePublicationAuthority(),client,requireLive,
                MetaCallDeadline.start(elected.deadline(),Duration.ofMinutes(1)),reserved,producer,verifier,issue,wire,stage,append);
    }

    private static Member select(WorkerInfo info, MetaBlobSourceElection.Allocated elected, CoordinatorMetaRuntime runtime,
            WorkerNativeDatasetControl.GenesisRole role, OrdinaryFileDeployment.Roster roster) {
        var matching=roster.peers().entrySet().stream().filter(v->NativeDatasetControlBootstrap.matchesRegisteredPeer(v.getValue(),info)).toList();
        if (matching.size()!=1) throw new SecurityException("Missing or ambiguous registered peer");
        var selected=matching.get(0);
        return new Member(info,runtime.workerRegistry().existingNativeStage(hex(selected.getKey()),selected.getValue(),
                hex(role.release().inventorySha256()),elected.deadline()));
    }

    Prepared prepare() throws IOException {
        final int bound=16*1024*1024;
        var io=allocated.frames();
        byte[] bytes=input.toByteArray();
        var prepared=io.prepare(allocated.write().fingerprint()+"/"+issue.requestSha256()+".pb",bytes,issue.requestSha256(),bound);
        confirmed(new SourcePublicationIntentCodec.FrameReserve(issue,new ObjectTarget(prepared.target(),prepared.digest())));
        var start=command(new SourcePublicationIntentCodec.FrameStart());
        if (!enter(start)) throw new IOException("Frame START already entered; resolve original version, never repeat PUT");
        var sha=Sha256Digests.sha256();sha.update("PANGROVA-META-ORIGINAL-INPUT-FRAME-START-V17\0".getBytes(StandardCharsets.US_ASCII));
        sha.update(hex(allocated.write().fingerprint()).toByteArray());sha.update(start.operationId().toByteArray());
        String started=HexFormat.of().formatHex(sha.digest());
        live.run();workflow.requireLive();
        var version=ReservedObjectTransfer.putOriginal(io.provider().accessor(io.location().profile()),io.location(),prepared.path(),
                prepared.target(),new ByteArrayInputStream(bytes),"application/x-protobuf",Duration.ofNanos(workflow.remainingNanos()));
        var ref=new ObjectRef(version,prepared.digest());
        confirmed(new SourcePublicationIntentCodec.FrameAck(started,ref));
        if (!io.location().requireRevisionPath(io.provider().storageType(),version).equals(prepared.path())
                || !Arrays.equals(bytes,io.read(version,prepared.digest(),bound,workflow,live))) throw new IOException("Original GENESIS exact frame differs");
        var frame=new SourcePublicationIntentCodec.StageInputFrame(allocated.write().fingerprint(),issue.allocationSha256(),allocated.cohortSha256(),
                ref,issue.producer(),issue.transaction(),issue.timestampNanos(),issue.stageBytes(),issue.metadataBytes(),allocated.rows());
        confirmed(new SourcePublicationIntentCodec.FrameVerify(started,frame));
        var first=enter(command(new SourcePublicationIntentCodec.Issue(issue)));
        var type=first ? RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE
                : RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE;
        var selecting=original.toBuilder();
        if (first) {selecting.setInput(input);witness.ifPresent(selecting::setExtentSuccessorWitness);}
        var request=selecting.build();
        var result=call(type,request);
        if (result.getState()!=LanceBlobStageControlResult.State.PRESENT || !result.hasInventory()) throw new IOException("Original Native stage absent");
        return new Prepared(this,result.getInventory());
    }

    private org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt member(LanceBlobStageInventory inventory,int ordinal)
            throws IOException {
        var m=inventory.getMembers(ordinal);
        boolean first=enter(command(new SourcePublicationIntentCodec.Start(ordinal,verifier.proof())));
        var request=org.pangrova.protocol.v2.LanceBlobStageMemberRequest.newBuilder().setStage(original).setOrdinal(ordinal)
                .setMember(m).setInventorySha256(inventory.getInventorySha256()).build();
        var put=memberCall(producer,first?RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT
                :RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE,request);
        if (put.getState()!=org.pangrova.protocol.v2.LanceBlobStageMemberResult.State.ACKNOWLEDGED || !put.hasRevision()) {
            throw new IOException("Cannot establish the original member PUT version");
        }
        var checked=memberCall(verifier,RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY,
                request.toBuilder().setAcknowledgedRevision(put.getRevision()).setOriginalMetaVerifier(verifier.live().workerExecutionIdentity().toProto()).build());
        if (checked.getState()!=org.pangrova.protocol.v2.LanceBlobStageMemberResult.State.VERIFIED
                || !checked.getRevision().equals(put.getRevision()) || !checked.getSha256().equals(put.getSha256())) {
            throw new IOException("Independent Worker did not verify original member");
        }
        return new org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt(
                reservation.base().datasetUri()+"/"+m.getRelativePath(),org.pangrova.protocol.storage.ObjectRevisionCodec.decode(checked.getRevision()),
                HexFormat.of().formatHex(checked.getSha256().toByteArray()));
    }

    private org.pangrova.protocol.v2.LanceBlobStageMemberResult memberCall(Member member,RuntimeCommandType type,
            org.pangrova.protocol.v2.LanceBlobStageMemberRequest request) throws IOException {
        org.pangrova.protocol.catalog.LanceBlobStageMemberCodec.requireRequest(type,request);live.run();workflow.requireLive();
        var reply=nativeControl.call(member.endpoint(),RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(type).setPayload(Any.pack(request)).build(),allocated.deadline().toEpochMilli());
        if (!reply.getSuccess()) throw new IOException("Native member holder did not confirm");
        return org.pangrova.protocol.catalog.LanceBlobStageMemberCodec.requireResult(type,request,
                reply.getPayload().unpack(org.pangrova.protocol.v2.LanceBlobStageMemberResult.class));
    }

    org.pangrova.connector.api.write.CommittedWrite publish(Prepared prepared,
            org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobExtentApproval genesis,
            MetaWriteJournal.Selected journal) throws IOException {
        if (prepared.owner()!=this || !issue.producer().equals(producer.proof())) throw new SecurityException("Foreign native stage");
        var grant=new LanceBlobStageEvidence.Expected(issue.transaction(),issue.timestampNanos(),issue.stageBytes(),issue.metadataBytes());
        org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.Origin origin=append.isPresent()
                ?append.orElseThrow().parent().successor(original.getCatalog()).prior()
                :org.pangrova.protocol.catalog.LanceBlobExtentProfile.genesis(reservation,original.getCatalog());
        var initial=org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.initial(reservation,grant,origin,prepared.inventory().toByteArray());
        var refs=new java.util.ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        for (int i=0;i<prepared.inventory().getMembersCount();i++) refs.add(member(prepared.inventory(),i));
        var finalize=original.toBuilder().setExtentFinalize(org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.request(reservation,initial,refs)).build();
        var joined=call(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT,finalize);
        if (joined.getState()==LanceBlobStageControlResult.State.ABSENT) joined=call(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT,finalize);
        if (joined.getState()!=LanceBlobStageControlResult.State.PRESENT) throw new IOException("Original final pack absent");
        var complete=org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.finalInventory(reservation,grant,initial,origin,refs,joined.getInventory().toByteArray());
        refs.add(member(complete,complete.getMembersCount()-1));
        var retired=call(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE,original);
        if (retired.getState()!=LanceBlobStageControlResult.State.RETIRED) throw new IOException("Native producer not physically retired");
        var acknowledged=call(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT,
                original.toBuilder().setRetirementResponseSha256(hex(Sha256Digests.sha256Hex(retired.toByteArray()))).build());
        if (acknowledged.getState()!=LanceBlobStageControlResult.State.ACKNOWLEDGED) throw new IOException("Original retirement acknowledgement unknown");
        var selection=append.isPresent()?org.pangrova.protocol.catalog.LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(),complete,
                input.getAppendBase(),issue.metadataBytes(),retired.toByteArray(),refs,
                input.getAllocation().hasRetainedMedia()?Optional.of(input.getAllocation().getRetainedMedia()):Optional.empty(),
                input.getAllocation().hasRetainedFile()?Optional.of(input.getAllocation().getRetainedFile()):Optional.empty()).wireSelection()
                :org.pangrova.protocol.catalog.LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(),complete,
                input.getCreateReservation(),issue.metadataBytes(),retired.toByteArray(),refs).wireSelection();
        var request=org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest.newBuilder().setStage(observerStage()).setSelection(selection).build();
        var observer=org.pangrova.protocol.catalog.LanceBlobCandidateCodec.observerCall(request,verifier.live().workerExecutionIdentity().toProto());
        String requestSha=HexFormat.of().formatHex(observer.sha256());
        String id=Sha256Digests.sha256Hex("pgv-meta-blob-observer-v17\0"+allocated.allocationSha256()+requestSha).substring(0,32);
        var originalSelection=selection.toByteArray();
        var selectionSha=Sha256Digests.sha256Hex(originalSelection);
        var selectionFrame=observerFrame(originalSelection,selectionSha);
        var observerProof=new SourcePublicationIntentCodec.ObserverIssue(verifier.proof(),id,requestSha,selectionSha,selectionFrame);
        if (!enter(command(new SourcePublicationIntentCodec.IssueObserver(observerProof,selection)))) throw new IOException("Observer already entered; no second physical observation");
        var actual=observer.issue(new org.pangrova.connector.api.metadata.SourcePrepareInvocation(reservation.executionId(),
                reservation.fingerprint(),id,0,"",verifier.endpoint().toString(),observer.sha256()));
        live.run();workflow.requireLive();
        var reply=nativeControl.call(verifier.endpoint(),RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE)
                .setPayload(Any.pack(actual)).build(),allocated.deadline().toEpochMilli());
        if (!reply.getSuccess()) throw new IOException("Independent original candidate outcome unknown");
        var witness=reply.getPayload().unpack(org.pangrova.protocol.v2.LanceBlobCandidateObserveResult.class);
        org.pangrova.protocol.catalog.LanceBlobCandidateCodec.requireResult(actual,witness);
        var seal=authority.originalPreparation(allocated.write(),new SourcePublicationIntentCodec.SealGenesisObservation(witness),allocated.deadline());
        live.run();
        if (!(authority.mutate(seal,workflow) instanceof SourcePublicationAuthorityClient.Known known)
                || !known.receipt().hasPrepared() || !hex(allocated.allocationSha256()).equals(known.receipt().getPrepared().getAllocationSha256())) {
            throw new IOException("Actual elected allocation did not seal");
        }
        var closed=known.receipt().getPrepared();
        var candidate=new SourcePublicationIntentCodec.Acceptance(allocated.authorizationSha256(),allocated.fragmentsSha256(),
                HexFormat.of().formatHex(closed.getStageSha256().toByteArray()),HexFormat.of().formatHex(closed.getCandidateSha256().toByteArray()));
        var op=hex(Sha256Digests.sha256Hex("pgv-meta-blob-original-accept-v17\0"+allocated.allocationSha256()+candidate.candidateSha256()));
        var manifest=HexFormat.of().formatHex(selection.getManifest().getContentSha256().getDigest().toByteArray());
        var proposal=SourcePublicationIntentCodec.accept(allocated.write(),candidate,journal.permit(),op,allocated.deadline());
        var accept=authority.originalAcceptance(allocated.write(),candidate,manifest,journal.permit(),op,allocated.deadline());
        live.run();journal.genesisCandidate(genesis,proposal,allocated.deadline(),workflow);
        boolean committed;
        try {
            committed=authority.mutate(accept,workflow) instanceof SourcePublicationAuthorityClient.Known;
        } catch (io.grpc.StatusRuntimeException uncertain) {
            var code=uncertain.getStatus().getCode();
            if (code!=io.grpc.Status.Code.UNAVAILABLE && code!=io.grpc.Status.Code.DEADLINE_EXCEEDED
                    && code!=io.grpc.Status.Code.UNKNOWN) throw uncertain;
            committed=false;
        }
        // Resolve only the original canonical proposal; never mutate twice after an uncertain response.
        if (!committed && !(authority.resolve(accept,allocated.deadline(),workflow) instanceof SourcePublicationAuthorityClient.Known))
            throw new IOException("Original SQL source final CAS remains unknown");
        journal.confirmExtent(genesis,proposal,allocated.write().fingerprint(),allocated.write().baseHeadRevision(),allocated.deadline(),workflow);
        OriginalBlobConfirmationObservation.confirmed(reservation.executionId(), () ->
                new OriginalBlobConfirmationObservation.Confirmed(reservation.fingerprint(),producer.endpoint().toString(),
                        producer.live().workerExecutionIdentity().toProto(),verifier.endpoint().toString(),
                        verifier.live().workerExecutionIdentity().toProto(),issue.invocationId(),id,requestSha,
                        selectionSha,retired,selection,witness));
        return org.pangrova.connector.api.write.CommittedWrite.append(allocated.rows());
    }

    private LanceBlobStageControlRequest observerStage() {
        var stage=original.toBuilder();witness.ifPresent(stage::setExtentSuccessorWitness);return stage.build();
    }

    /** The same independent observer receives exactly these bytes. Never substitute a current object version. */
    private ObjectRef observerFrame(byte[] originalBytes,String sha) throws IOException {
        var io=allocated.frames();var path=allocated.write().fingerprint()+"/"+sha+".pb";
        var prepared=io.prepare(path,originalBytes,sha,400*1024);
        live.run();workflow.requireLive();
        var accessor=io.provider().accessor(io.location().profile());
        var version=ReservedObjectTransfer.putOriginal(accessor,io.location(),path,prepared.target(),
                new ByteArrayInputStream(originalBytes),"application/x-protobuf",Duration.ofNanos(workflow.remainingNanos()));
        if (!io.location().requireRevisionPath(io.provider().storageType(),version).equals(path)
                || !Arrays.equals(originalBytes,io.read(version,sha,400*1024,workflow,live))) throw new IOException("Original observer frame differs");
        return new ObjectRef(version,sha);
    }

    static ByteString hex(String value) { return ByteString.copyFrom(HexFormat.of().parseHex(value)); }
    SourcePublicationAuthorityClient.OriginalCall command(SourcePublicationIntentCodec.StageAction action) {
        var op=hex(Sha256Digests.sha256Hex("pgv-meta-blob-stage-v17\0"+allocated.allocationSha256()+":"+issue.invocationId()+":"
                +action.tag()+":"+action.ordinal().orElse(-1)));
        return authority.originalStage(allocated.write(),allocated.write().owner().coordinatorCertificate(),action,op,allocated.deadline());
    }
    private boolean enter(SourcePublicationAuthorityClient.OriginalCall call) throws IOException {
        live.run();
        var outcome=authority.mutate(call,workflow);
        if (outcome instanceof SourcePublicationAuthorityClient.Entered entered) {entered.claim(call,workflow);return true;}
        if (outcome instanceof SourcePublicationAuthorityClient.Known) return false;
        throw new IOException("Original stage IO entry uncertain; never repeat physical PUT");
    }
    private void confirmed(SourcePublicationIntentCodec.StageAction action) throws IOException {
        live.run();
        if (!(authority.mutate(command(action),workflow) instanceof SourcePublicationAuthorityClient.Known known)
                || known.receipt().getStageProgress().getAction()!=action.tag()) throw new IOException("Original stage transition unavailable");
    }
    LanceBlobStageControlResult call(RuntimeCommandType type,LanceBlobStageControlRequest request) throws IOException {
        live.run();workflow.requireLive();
        LanceBlobStageControlCodec.requireRequest(type,request);
        var result=nativeControl.call(producer.endpoint(),RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(type).setPayload(Any.pack(request)).build(),allocated.deadline().toEpochMilli());
        if (!result.getSuccess()) throw new IOException("Native producer did not confirm stage operation");
        return LanceBlobStageControlCodec.requireResult(type,request,result.getPayload().unpack(LanceBlobStageControlResult.class));
    }
}
