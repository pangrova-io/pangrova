package org.pangrova.testing.integration.e2e.speculation;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.pangrova.testing.integration.e2e.speculation.PaimonSealedTakeoverFixtureMain.digest;
import static org.pangrova.testing.integration.e2e.speculation.PaimonSealedTakeoverFixtureMain.text;
import static org.pangrova.testing.integration.e2e.speculation.PaimonSealedTakeoverFixtureMain.uuid;

/** Original known commits lose their replies on the authenticated channel; only lookup may complete the unknown result. */
final class PaimonOriginalCompactionReplies implements ClientInterceptor {
    private final Path directory;
    private final java.util.concurrent.ConcurrentMap<String,SourceAuthorityMutationRequest> originals=new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentMap<SourceAuthorityMutationRequest,SourceAuthorityMutationReceipt> receipts=new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.Set<String> lost=java.util.concurrent.ConcurrentHashMap.newKeySet();
    PaimonOriginalCompactionReplies(Path directory){this.directory=directory;}
    @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> method,CallOptions options,Channel channel){
        return new SimpleForwardingClientCall<>(channel.newCall(method,options)){
            volatile SourceAuthorityMutationRequest sent;
            volatile String key;
            volatile boolean lookup;
            private boolean drop;
            @Override public void sendMessage(Q message){
                try{
                    if(Files.isRegularFile(directory.resolve("lost-positive-target"))){
                        if(message instanceof SourceAuthorityMutationRequest request && request.hasCompactionPage()){
                            var selected=select(request);
                            if(selected!=null){
                                var prior=originals.putIfAbsent(selected,request);
                                if(prior!=null)throw new AssertionError("A Paimon compaction original was resubmitted rather than resolved: "+selected);
                                sent=request;key=selected;
                            }
                        }else if(message instanceof ResolveSourceAuthorityRequest status && receipts.containsKey(status.getOriginal())){
                            sent=status.getOriginal();key=select(sent);lookup=true;
                        }
                    }
                }catch(IOException invalid){throw new UncheckedIOException(invalid);}
                super.sendMessage(message);
            }
            @Override public void start(Listener<S> listener,Metadata headers){
                super.start(new SimpleForwardingClientCallListener<>(listener){
                    @Override public void onMessage(S result){
                        try{
                            if(sent!=null && key!=null && !lookup && result instanceof SourceAuthorityMutationResponse r && r.hasReceipt()){
                                var ack=r.getReceipt();var sha=Sha256Digests.sha256();
                                sha.update("PANGROVA-META-COMPACTION-PAGE-V17\0".getBytes(StandardCharsets.US_ASCII));
                                sha.update(sent.getCompactionPage().getCanonicalOriginalBody().asReadOnlyByteBuffer());
                                if(ack.getAppliedRevision()<=0 || !ack.getOriginalDeadline().equals(sent.getAbsoluteDeadline())
                                        || !ack.getIntentSha256().equals(sent.getIntentSha256()) || !ack.getOperationId().equals(sent.getOperationId())
                                        || !ack.hasCompactionPageSha256() || !ByteString.copyFrom(sha.digest()).equals(ack.getCompactionPageSha256())){
                                    throw new AssertionError("Wrong Paimon compaction original commit");
                                }
                                var phase=key.substring(0,key.indexOf('_'));
                                var line=List.of(HexFormat.of().formatHex(ack.getOperationId().toByteArray()),Long.toString(ack.getAppliedRevision()),
                                        HexFormat.of().formatHex(ack.getCompactionPageSha256().toByteArray()));
                                Files.write(directory.resolve("applied-"+key),line,StandardOpenOption.CREATE_NEW);
                                if(lost.add(phase)){
                                    receipts.put(sent,ack);drop=true;return;
                                }
                            }else if(sent!=null && lookup && result instanceof ResolveSourceAuthorityResponse r && r.hasReceipt()){
                                var ack=r.getReceipt();if(!ack.equals(receipts.get(sent)))throw new AssertionError("Different resolved original Paimon commit");
                                Files.write(directory.resolve("lookup-"+key),List.of(HexFormat.of().formatHex(ack.getOperationId().toByteArray()),
                                        Long.toString(ack.getAppliedRevision()),HexFormat.of().formatHex(ack.getCompactionPageSha256().toByteArray())),
                                        StandardOpenOption.CREATE_NEW);
                            }
                        }catch(IOException failure){throw new UncheckedIOException(failure);}
                        super.onMessage(result);
                    }
                    @Override public void onClose(Status status,Metadata trailers){
                        super.onClose(drop && status.isOk()?Status.UNAVAILABLE.withDescription("Lost original Paimon metadata answer"):status,trailers);
                    }
                },headers);
            }
        };
    }
    private String select(SourceAuthorityMutationRequest request)throws IOException{
        var body=request.getCompactionPage();
        if(body.getSchemaVersion()!=1 || body.getKind()!=SourceIntentKind.SOURCE_INTENT_KIND_COMPACTION_PAGE_VALUE
                || body.getCanonicalOriginalBody().size()>65536)return null;
        try(var in=new DataInputStream(body.getCanonicalOriginalBody().newInput())){
            var execution=text(in);text(in);text(in);if(in.readLong()<=0)return null;in.skipNBytes(32);if(in.readLong()<=0)return null;
            int action=in.readUnsignedByte();if(action!=5 && action!=9)return null;
            if(action==5 && (in.readBoolean() || in.readBoolean()))return null;
            var table=uuid(in);var run=uuid(in);long epoch=in.readLong(),ordinal=in.readLong();
            if(epoch<=0 || ordinal<0 || !execution.equals(run.toString()))return null;
            var target=Files.readAllLines(directory.resolve("lost-positive-target"));
            if(!target.get(0).equals(table.toString()))return null;
            if(action==9){
                digest(in);long snapshot=in.readLong();int kind=in.readUnsignedByte();
                if(ordinal!=0 || !target.get(1).equals(Long.toString(snapshot)) || (kind!=2 && kind!=3))return null;
                return (kind==2?"retain_":"publish_")+run;
            }
            int type=in.readUnsignedByte();
            if(type!=2 && type!=3)return null;
            var group=type==3?in.readLong():-1;
            var attempt=type==3?uuid(in):new UUID(0,0);
            if(type==3)digest(in);
            int phase=in.readUnsignedByte();if(phase==2)digest(in);
            for(int i=0;i<7;i++)text(in);in.skipNBytes(24);var snapshot=in.readLong();in.skipNBytes(96);
            if(!target.get(1).equals(Long.toString(snapshot)))return null;
            int slots=in.readUnsignedByte();
            if(type==2 && phase==1 && slots==0 && ordinal==0)return "start_"+run;
            if(type!=3)return null;
            if(phase==2)return "stage_"+run+"_"+ordinal+"_"+group+"_"+attempt;
            String acknowledged=null;
            for(int i=0;i<slots;i++){
                in.readUnsignedByte();var slot=uuid(in);text(in);in.readLong();digest(in);int state=in.readUnsignedByte();
                if(state>=2)text(in);
                if(state==2) {if(acknowledged!=null)return null;acknowledged=slot.toString();}
                else if(state!=3)return null;
            }
            return in.read()==-1 && phase==1 && acknowledged!=null?"object_"+run+"_"+attempt+"_"+acknowledged:null;
        }
    }
}
