import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import org.pangrova.protocol.meta.v1.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;

/** Generated product schema fixture: no actor/credential or service claim. */
public final class RegistryWireOracle {
 static final ByteString SCOPE=ByteString.copyFromUtf8("system/worker-registry/v1");
 static final ReadRoute ROUTE=ReadRoute.newBuilder().setClusterIncarnation(ByteString.copyFromUtf8("cluster")).setGroupId(ByteString.copyFromUtf8("system")).setScopeId(SCOPE).setOwnerEpoch(1).setDirectoryRevision(1).setAuthorityEpoch(1).build();
 static final WorkerProcessIdentity A=WorkerProcessIdentity.newBuilder().setWorkerId("worker-A").setAdmissionDomainId("00000000-0000-0000-0000-000000000001").setIncarnationId("00000000-0000-0000-0000-000000000002").build();
 static final WorkerProcessIdentity B=A.toBuilder().setIncarnationId("00000000-0000-0000-0000-000000000003").build();
 static final WorkerProcessFence F=WorkerProcessFence.newBuilder().setIdentity(A).setGeneration(1).setFencingToken(1).build();
 static final ByteString SHA=ByteString.copyFrom(new byte[32]);
 static AnchorInstant t(long sec){return AnchorInstant.newBuilder().setEpochSecond(sec).setNano(0).build();}
 static RaftLogId log(long index){return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(index).build();}
 static WorkerRegistration registration(WorkerProcessIdentity id){return WorkerRegistration.newBuilder().setIdentity(id).setHost("worker.example").setHttpPort(8090).setTransportPort(8091).setResultPort(0).setCopyTlsPort(8092).setProtocolVersion(2).setRackId("").addDataLocality("").addDataLocality("zone-A").setCapabilityInventory(ByteString.copyFrom(new byte[]{8,2})).setShuffle(WorkerShuffleDeployment.newBuilder().setMode(WorkerShuffleDeployment.Mode.REMOTE).setProvider("s3")).setCdcIngestSupported(false).setStage(WorkerStagePreparation.newBuilder().setMode(WorkerStagePreparation.Mode.EXACT_VERSIONED).setBackendScopeSha256(SHA).setMaxSourceBytes(1024).addAllowedMimeTypes("image/jpeg").addAllowedMimeTypes("video/mp4")).build();}
 static byte[] utf(String s){return s.getBytes(StandardCharsets.UTF_8);}
 static void frame(DataOutputStream o,byte[] a)throws IOException{o.writeShort(a.length);o.write(a);}
 static void longText(DataOutputStream o,String s)throws IOException{byte[] a=utf(s);o.writeInt(a.length);o.write(a);}
 static void identity(DataOutputStream o,WorkerProcessIdentity id)throws IOException{frame(o,utf(id.getWorkerId()));frame(o,utf(id.getAdmissionDomainId()));frame(o,utf(id.getIncarnationId()));}
 static void fence(DataOutputStream o,WorkerProcessFence f)throws IOException{identity(o,f.getIdentity());o.writeLong(f.getGeneration());o.writeLong(f.getFencingToken());}
 static void instant(DataOutputStream o,AnchorInstant i)throws IOException{o.writeLong(i.getEpochSecond());o.writeInt(i.getNano());}
 static void reg(DataOutputStream o,WorkerRegistration r)throws IOException{
  identity(o,r.getIdentity());frame(o,utf(r.getHost()));o.writeShort(r.getHttpPort());o.writeShort(r.getTransportPort());o.writeShort(r.getProtocolVersion());o.writeBoolean(r.hasRackId());if(r.hasRackId())longText(o,r.getRackId());o.writeInt(r.getDataLocalityCount());for(var v:r.getDataLocalityList())longText(o,v);o.writeShort(r.getResultPort());o.writeShort(r.getCopyTlsPort());o.writeByte(r.hasShuffle()?r.getShuffle().getModeValue():0);if(r.hasShuffle()&&r.getShuffle().getMode()==WorkerShuffleDeployment.Mode.REMOTE)frame(o,utf(r.getShuffle().getProvider()));o.writeBoolean(r.getCdcIngestSupported());o.writeByte(r.hasStage()?r.getStage().getModeValue():0);if(r.hasStage()){o.write(r.getStage().getBackendScopeSha256().toByteArray());o.writeLong(r.getStage().getMaxSourceBytes());o.writeShort(r.getStage().getAllowedMimeTypesCount());for(var m:r.getStage().getAllowedMimeTypesList())frame(o,utf(m));}o.writeInt(r.getCapabilityInventory().size());o.write(r.getCapabilityInventory().toByteArray());
 }
 static ByteString digest(WorkerMutationRequest r)throws Exception{
  var bytes=new ByteArrayOutputStream();var o=new DataOutputStream(bytes);o.write(utf("PANGROVA-META-INTENT-V1\0WORKER_MEMBERSHIP\0"));frame(o,r.getRoute().getScopeId().toByteArray());frame(o,r.getOperationId().toByteArray());
  switch(r.getActionCase()){
   case REGISTER->{var a=r.getRegister();identity(o,a.getRegistration().getIdentity());o.writeByte(1);o.writeByte(1);o.writeByte(0);reg(o,a.getRegistration());o.writeLong(a.getLeaseMillis());}
   case REFRESH->{var a=r.getRefresh();identity(o,a.getRegistration().getIdentity());o.writeByte(1);o.writeByte(2);o.writeByte(1);fence(o,a.getExpected());reg(o,a.getRegistration());o.writeLong(a.getLeaseMillis());}
   case REPLACE->{var a=r.getReplace();identity(o,a.getRegistration().getIdentity());o.writeByte(1);o.writeByte(3);o.writeByte(1);fence(o,a.getExpectedPredecessor());reg(o,a.getRegistration());o.writeLong(a.getLeaseMillis());}
   case RENEW->{var a=r.getRenew();identity(o,a.getExpected().getIdentity());o.writeByte(2);fence(o,a.getExpected());o.writeLong(a.getLeaseMillis());}
   case MARK_READY->{var a=r.getMarkReady();identity(o,a.getExpected().getIdentity());o.writeByte(3);fence(o,a.getExpected());o.writeLong(a.getRegistrationRevision());o.write(a.getRegistrationRecordSha256().toByteArray());}
   case BEGIN_DRAIN->{var a=r.getBeginDrain();identity(o,a.getExpected().getIdentity());o.writeByte(4);fence(o,a.getExpected());}
   case UNREGISTER->{var a=r.getUnregister();identity(o,a.getExpected().getIdentity());o.writeByte(5);fence(o,a.getExpected());}
   default->throw new IllegalArgumentException("absent action");
  }instant(o,r.getAbsoluteDeadline());o.flush();return ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
 }
 static WorkerMutationRequest.Builder req(int op){return WorkerMutationRequest.newBuilder().setRoute(ROUTE).setOperationId(ByteString.copyFrom(new byte[]{(byte)op})).setAbsoluteDeadline(t(100));}
 static WorkerMutationRequest seal(WorkerMutationRequest.Builder b)throws Exception{return b.setIntentSha256(digest(b.build())).build();}
 static void emit(PrintWriter out,String name,String type,boolean ok,Message m){out.printf("%s\t%s\t%s\t%s%n",name,type,ok,HexFormat.of().formatHex(m.toByteArray()));}
 static ByteString staticDigest(long stat,String pool)throws Exception{var bytes=new ByteArrayOutputStream();var out=new DataOutputStream(bytes);fence(out,F);out.writeLong(stat);instant(out,t(10));reg(out,registration(A));out.writeBoolean(pool!=null);if(pool!=null)longText(out,pool);out.flush();return ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));}
 static ByteString payloadDigest()throws Exception{var bytes=new ByteArrayOutputStream();var out=new DataOutputStream(bytes);reg(out,registration(A));out.flush();return ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));}
 static WorkerLease lease(long revision,long stat)throws Exception{return lease(revision,stat,null);}
 static WorkerLease lease(long revision,long stat,String pool)throws Exception{return WorkerLease.newBuilder().setFence(F).setRevision(revision).setRegistrationRevision(stat).setRegistrationRecordSha256(staticDigest(stat,pool)).setLifecycle(WorkerLifecycle.WORKER_READY).setCommittedExpiresAt(t(90)).build();}
 static WorkerReadCut cut(long applied){return WorkerReadCut.newBuilder().setRoute(ROUTE).setGeneration(1).setActivationVersion(1).setApplied(log(applied)).setObservedAt(t(40)).setExpiresAt(t(60)).build();}
 static WorkerWatchPosition position(long seq,long index){return WorkerWatchPosition.newBuilder().setSequence(seq).setProducingLog(log(index)).build();}
 static WorkerWatchCursor cursor(long applied,long seq,long index){return WorkerWatchCursor.newBuilder().setRoute(ROUTE).setGeneration(1).setActivationVersion(1).setApplied(log(applied)).setAfter(position(seq,index)).setSealedToken(ByteString.copyFromUtf8("test-not-auth" )).build();}
 static Message parse(String type,byte[] b)throws Exception{return switch(type){case "mutation"->WorkerMutationRequest.parseFrom(b);case "receipt"->WorkerMutationResponse.parseFrom(b);case "point"->GetWorkerResponse.parseFrom(b);case "list"->ListWorkersResponse.parseFrom(b);case "watch"->WatchWorkersResponse.parseFrom(b);case "resolve"->ResolveWorkerOperationResponse.parseFrom(b);case "list-request"->ListWorkersRequest.parseFrom(b);case "watch-request"->WatchWorkersRequest.parseFrom(b);case "point-request"->GetWorkerRequest.parseFrom(b);case "resolve-request"->ResolveWorkerOperationRequest.parseFrom(b);default->throw new IllegalArgumentException(type);};}
 public static void main(String[] args)throws Exception{
  if(args[0].equals("check")){int n=0;for(String line:Files.readAllLines(Path.of(args[1]))){var v=line.split("\t",4);byte[] raw=HexFormat.of().parseHex(v[3]);if(!Arrays.equals(raw,parse(v[1],raw).toByteArray()))throw new AssertionError(v[0]);n++;}System.out.println("Java checked exact generated reciprocal "+n);return;}
  try(var out=new PrintWriter(Files.newBufferedWriter(Path.of(args[0])))){
   var initial=seal(req(1).setRegister(RegisterWorker.newBuilder().setRegistration(registration(A)).setLeaseMillis(20000)));emit(out,"register","mutation",true,initial);
   emit(out,"refresh","mutation",true,seal(req(2).setRefresh(RefreshWorker.newBuilder().setExpected(F).setRegistration(registration(A)).setLeaseMillis(20000))));
   emit(out,"replace","mutation",true,seal(req(3).setReplace(ReplaceWorker.newBuilder().setExpectedPredecessor(F).setRegistration(registration(B)).setLeaseMillis(20000))));
   var renew=seal(req(4).setRenew(RenewWorker.newBuilder().setExpected(F).setLeaseMillis(20000)));emit(out,"renew","mutation",true,renew);
   emit(out,"ready","mutation",true,seal(req(5).setMarkReady(MarkWorkerReady.newBuilder().setExpected(F).setRegistrationRevision(7).setRegistrationRecordSha256(SHA))));
   emit(out,"drain","mutation",true,seal(req(6).setBeginDrain(BeginWorkerDrain.newBuilder().setExpected(F))));emit(out,"unregister","mutation",true,seal(req(7).setUnregister(UnregisterWorker.newBuilder().setExpected(F))));
   emit(out,"missing-port-zero-presence","mutation",false,initial.toBuilder().setRegister(initial.getRegister().toBuilder().setRegistration(registration(A).toBuilder().clearResultPort())).build());
   emit(out,"missing-cdc-presence","mutation",false,initial.toBuilder().setRegister(initial.getRegister().toBuilder().setRegistration(registration(A).toBuilder().clearCdcIngestSupported())).build());
   emit(out,"unknown-shuffle-mode","mutation",false,initial.toBuilder().setRegister(initial.getRegister().toBuilder().setRegistration(registration(A).toBuilder().setShuffle(WorkerShuffleDeployment.newBuilder().setModeValue(999)))).build());
   emit(out,"wrong-scope","mutation",false,renew.toBuilder().setRoute(ROUTE.toBuilder().setScopeId(ByteString.copyFromUtf8("other"))).build());
   emit(out,"changed-digest","mutation",false,renew.toBuilder().setIntentSha256(SHA).build());emit(out,"missing-fence-generation","mutation",false,renew.toBuilder().setRenew(renew.getRenew().toBuilder().setExpected(F.toBuilder().clearGeneration())).build());
   emit(out,"missing-action","mutation",false,renew.toBuilder().clearRenew().build());
   var local=registration(A).toBuilder().setShuffle(WorkerShuffleDeployment.newBuilder().setMode(WorkerShuffleDeployment.Mode.LOCAL)).build();
   emit(out,"local-shuffle","mutation",true,seal(req(8).setRegister(RegisterWorker.newBuilder().setRegistration(local).setLeaseMillis(20000))));
   var ordinary=registration(A).toBuilder().clearShuffle().clearStage().clearRackId().setCopyTlsPort(0).build();
   emit(out,"ordinary-no-stage","mutation",true,seal(req(9).setRegister(RegisterWorker.newBuilder().setRegistration(ordinary).setLeaseMillis(20000))));
   emit(out,"invalid-port","mutation",false,initial.toBuilder().setRegister(initial.getRegister().toBuilder().setRegistration(registration(A).toBuilder().setHttpPort(65536))).build());
   emit(out,"remote-no-provider","mutation",false,initial.toBuilder().setRegister(initial.getRegister().toBuilder().setRegistration(registration(A).toBuilder().setShuffle(WorkerShuffleDeployment.newBuilder().setMode(WorkerShuffleDeployment.Mode.REMOTE)))).build());
   emit(out,"stage-no-tls","mutation",false,initial.toBuilder().setRegister(initial.getRegister().toBuilder().setRegistration(registration(A).toBuilder().setCopyTlsPort(0))).build());
   emit(out,"zero-generation","mutation",false,renew.toBuilder().setRenew(renew.getRenew().toBuilder().setExpected(F.toBuilder().setGeneration(0))).build());
   emit(out,"missing-token","mutation",false,renew.toBuilder().setRenew(renew.getRenew().toBuilder().setExpected(F.toBuilder().clearFencingToken())).build());
   emit(out,"missing-operation","mutation",false,renew.toBuilder().clearOperationId().build());
   emit(out,"zero-lease","mutation",false,renew.toBuilder().setRenew(renew.getRenew().toBuilder().setLeaseMillis(0)).build());
   var receipt=WorkerMutationReceipt.newBuilder().setOperationId(renew.getOperationId()).setIntentSha256(renew.getIntentSha256()).setAppliedRevision(8).setAbsoluteDeadline(t(100)).setMember(WorkerMemberApplied.newBuilder().setLease(lease(8,2)).setRegisteredAt(t(10)).setRegistrationPayloadSha256(payloadDigest()));
   emit(out,"receipt-member","receipt",true,WorkerMutationResponse.newBuilder().setReceipt(receipt).build());emit(out,"receipt-missing-result","receipt",false,WorkerMutationResponse.newBuilder().setReceipt(receipt.clone().clearMember()).build());
   var point=WorkerPointObservation.newBuilder().setCut(cut(8)).setWorkerId("worker-A").setFenced(WorkerFenced.newBuilder().setExpected(F));emit(out,"point-fenced","point",true,GetWorkerResponse.newBuilder().setObservation(point).build());emit(out,"point-wrong-id","point",false,GetWorkerResponse.newBuilder().setObservation(point.setWorkerId("other")).build());
   var member=WorkerMemberObservation.newBuilder().setRegistration(registration(A)).setLease(lease(8,2)).setRegisteredAt(t(10)).setTransportFenced(false);var page=WorkerListPage.newBuilder().setCut(cut(8)).addMembers(member).setCompleteWatchCursor(cursor(8,1,8));emit(out,"list-complete","list",true,ListWorkersResponse.newBuilder().setPage(page).build());emit(out,"list-missing-continuation","list",false,ListWorkersResponse.newBuilder().setPage(page.clearCompleteWatchCursor()).build());
   String pool="gpu/生产-🟢";
   var pooledMember=member.clone().setLease(lease(8,2,pool)).setQualifiedWorkerPoolId(pool);
   var pooledPage=WorkerListPage.newBuilder().setCut(cut(8)).addMembers(pooledMember).setCompleteWatchCursor(cursor(8,1,8));
   emit(out,"list-qualified-pool","list",true,ListWorkersResponse.newBuilder().setPage(pooledPage).build());
   String maxPool="🟢".repeat(255);emit(out,"list-qualified-pool-max-scalars","list",true,ListWorkersResponse.newBuilder().setPage(pooledPage.clone().setMembers(0,pooledMember.clone().setLease(lease(8,2,maxPool)).setQualifiedWorkerPoolId(maxPool))).build());
   String visibleControl="\u001c";emit(out,"list-qualified-pool-non-whitespace-scalar","list",true,ListWorkersResponse.newBuilder().setPage(pooledPage.clone().setMembers(0,pooledMember.clone().setLease(lease(8,2,visibleControl)).setQualifiedWorkerPoolId(visibleControl))).build());
   emit(out,"list-qualified-pool-digest-mismatch","list",false,ListWorkersResponse.newBuilder().setPage(pooledPage.clone().setMembers(0,pooledMember.clone().setQualifiedWorkerPoolId("another"))).build());
   String blank="\u0085\u00a0\u3000";emit(out,"list-qualified-pool-blank","list",false,ListWorkersResponse.newBuilder().setPage(pooledPage.clone().setMembers(0,pooledMember.clone().setLease(lease(8,2,blank)).setQualifiedWorkerPoolId(blank))).build());
   var applied=receipt.getMember().toBuilder().setLease(lease(8,2,pool)).setQualifiedWorkerPoolId(pool);
   var pooledReceipt=receipt.clone().setMember(applied);
   emit(out,"receipt-qualified-pool","receipt",true,WorkerMutationResponse.newBuilder().setReceipt(pooledReceipt).build());
   emit(out,"receipt-qualified-pool-digest-mismatch","receipt",false,WorkerMutationResponse.newBuilder().setReceipt(pooledReceipt.clone().setMember(applied.clone().setQualifiedWorkerPoolId("another"))).build());
   emit(out,"receipt-qualified-pool-blank","receipt",false,WorkerMutationResponse.newBuilder().setReceipt(pooledReceipt.clone().setMember(applied.clone().setLease(lease(8,2,blank)).setQualifiedWorkerPoolId(blank))).build());
   emit(out,"resolve-qualified-pool","resolve",true,ResolveWorkerOperationResponse.newBuilder().setReceipt(pooledReceipt).build());
   emit(out,"resolve-qualified-pool-digest-mismatch","resolve",false,ResolveWorkerOperationResponse.newBuilder().setReceipt(pooledReceipt.clone().setMember(applied.clone().setQualifiedWorkerPoolId("another"))).build());
   var watch=WorkerWatchPage.newBuilder().setCut(cut(9)).addEvents(WorkerWatchEvent.newBuilder().setPosition(position(2,9)).setLease(lease(9,2)).setRegistrationChanged(false).setTransportFenced(false)).setNext(cursor(9,2,9)).setHasMore(false);emit(out,"watch-event","watch",true,WatchWorkersResponse.newBuilder().setPage(watch).build());emit(out,"watch-missing-presence","watch",false,WatchWorkersResponse.newBuilder().setPage(watch.clearHasMore()).build());emit(out,"watch-cut-cursor-mismatch","watch",false,WatchWorkersResponse.newBuilder().setPage(watch.setHasMore(false).setNext(cursor(9,2,9).toBuilder().setActivationVersion(2))).build());
   var fencedMember=member.clone().setTransportFenced(true);
   emit(out,"list-transport-fenced","list",true,ListWorkersResponse.newBuilder().setPage(WorkerListPage.newBuilder().setCut(cut(8)).addMembers(fencedMember).setCompleteWatchCursor(cursor(8,1,8))).build());
   emit(out,"list-transport-fenced-missing","list",false,ListWorkersResponse.newBuilder().setPage(WorkerListPage.newBuilder().setCut(cut(8)).addMembers(fencedMember.clone().clearTransportFenced()).setCompleteWatchCursor(cursor(8,1,8))).build());
   var revoke=WorkerWatchEvent.newBuilder().setPosition(position(2,9)).setLease(lease(8,2)).setRegistrationChanged(false).setTransportFenced(true);
   var revokePage=WorkerWatchPage.newBuilder().setCut(cut(9)).addEvents(revoke).setNext(cursor(9,2,9)).setHasMore(false);
   emit(out,"watch-root-revoke","watch",true,WatchWorkersResponse.newBuilder().setPage(revokePage).build());
   emit(out,"watch-root-revoke-missing-flag","watch",false,WatchWorkersResponse.newBuilder().setPage(revokePage.clone().setEvents(0,revoke.clone().clearTransportFenced())).build());
   emit(out,"watch-root-revoke-static-change","watch",false,WatchWorkersResponse.newBuilder().setPage(revokePage.clone().setEvents(0,revoke.clone().setRegistrationChanged(true))).build());
   emit(out,"watch-root-revoke-new-lease","watch",false,WatchWorkersResponse.newBuilder().setPage(revokePage.clone().setEvents(0,revoke.clone().setLease(lease(9,2)))).build());
   var freshList=ListWorkersRequest.newBuilder().setRoute(ROUTE).setAbsoluteDeadline(t(100)).setMaxMembers(128).setMaxResponseBytes(8*1024*1024).setFresh(StartWorkerList.newBuilder());
   emit(out,"list-fresh","list-request",true,freshList.build());emit(out,"list-too-many","list-request",false,freshList.setMaxMembers(129).build());
   emit(out,"list-page-token","list-request",true,freshList.setMaxMembers(1).setPageToken(ByteString.copyFromUtf8("test-not-auth")).build());emit(out,"list-empty-token","list-request",false,freshList.setPageToken(ByteString.EMPTY).build());
   var watchReq=WatchWorkersRequest.newBuilder().setRoute(ROUTE).setAbsoluteDeadline(t(100)).setCursor(cursor(8,1,8)).setMaxEvents(1).setMaxResponseBytes(4096);
   emit(out,"watch-request","watch-request",true,watchReq.build());emit(out,"watch-missing-seal","watch-request",false,watchReq.setCursor(cursor(8,1,8).toBuilder().clearSealedToken()).build());
   var pointReq=GetWorkerRequest.newBuilder().setRoute(ROUTE).setAbsoluteDeadline(t(100)).setWorkerId("worker-A").setExpected(F);emit(out,"point-request","point-request",true,pointReq.build());emit(out,"point-expected-other-id","point-request",false,pointReq.setWorkerId("other").build());
   var resolveReq=ResolveWorkerOperationRequest.newBuilder().setRoute(ROUTE).setAbsoluteDeadline(t(100)).setOperationId(renew.getOperationId()).setIntentSha256(renew.getIntentSha256());emit(out,"resolve-request","resolve-request",true,resolveReq.build());emit(out,"resolve-request-no-op","resolve-request",false,resolveReq.clearOperationId().build());
   emit(out,"duplicate-worker","list",false,ListWorkersResponse.newBuilder().setPage(page.setCompleteWatchCursor(cursor(8,1,8)).addMembers(member)).build());
   emit(out,"list-other-cut","list",false,ListWorkersResponse.newBuilder().setPage(page.clearMembers().addMembers(member).setCompleteWatchCursor(cursor(7,1,7))).build());
   emit(out,"point-known-absent","point",true,GetWorkerResponse.newBuilder().setObservation(WorkerPointObservation.newBuilder().setCut(cut(8)).setWorkerId("worker-A").setAbsent(WorkerKnownAbsent.newBuilder())).build());
   emit(out,"point-unknown","point",true,GetWorkerResponse.newBuilder().setUnavailable(WorkerUnavailable.newBuilder().setReason(WorkerUnavailable.Reason.NO_QUORUM)).build());
   emit(out,"watch-resync","watch",true,WatchWorkersResponse.newBuilder().setResyncRequired(WorkerResyncRequired.newBuilder()).build());
   emit(out,"point-unknown-reason","point",false,GetWorkerResponse.newBuilder().setUnavailable(WorkerUnavailable.newBuilder().setReasonValue(999)).build());
   var absent=WorkerReceiptAbsent.newBuilder().setCut(cut(8)).setOperationId(renew.getOperationId()).setIntentSha256(renew.getIntentSha256());emit(out,"receipt-absent","resolve",true,ResolveWorkerOperationResponse.newBuilder().setAbsent(absent).build());emit(out,"receipt-absent-missing-digest","resolve",false,ResolveWorkerOperationResponse.newBuilder().setAbsent(absent.clearIntentSha256()).build());
  }
 }
}
