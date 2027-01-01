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
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.server.coordinator.bootstrap.PaimonPreparedRecoveryProcess.Cut;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.pangrova.testing.integration.e2e.speculation.PaimonSealedTakeoverFixtureMain.digest;
import static org.pangrova.testing.integration.e2e.speculation.PaimonSealedTakeoverFixtureMain.text;
import static org.pangrova.testing.integration.e2e.speculation.PaimonSealedTakeoverFixtureMain.uuid;

/** Holds the actual predecessor's accepted metadata BEGIN before the SDK sees it; never creates a failed record. */
record PaimonUnsubmittedBoundary(Path directory) implements ClientInterceptor {
    private static final UUID NONE=new UUID(0,0);
    @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> method,CallOptions options,Channel channel) {
        return new SimpleForwardingClientCall<>(channel.newCall(method,options)){
            volatile Cut selected;
            volatile SourceAuthorityMutationRequest submitted;
            @Override public void sendMessage(Q request){
                try {
                    if (Files.isRegularFile(directory.resolve("fail-target"))) {
                        if (request instanceof SourceAuthorityMutationRequest original && original.hasCompactionPage()) {
                            selected=cut(original); submitted=original;
                        }else if (request instanceof ExecutionOwnerMutationRequest retire && retire.hasRetireOwner()
                                && Files.isRegularFile(directory.resolve("hold-first-retire"))
                                && Files.isRegularFile(directory.resolve("failed-cut"))){
                            var first=Cut.read(directory.resolve("failed-cut"));var grant=retire.getRetireOwner().getExpected();
                            if (first.pid()==ProcessHandle.current().pid() && retire.getExecutionId().equals(first.run().toString())
                                    && grant.getOwnerIncarnation().equals(first.incarnation()) && grant.getFencingToken()==first.executionFence()){
                                marker("first-retire-held",first.lines());
                                hold("hold-first-retire");
                            }
                        }
                    }
                }catch(IOException failure){throw new UncheckedIOException(failure);}
                super.sendMessage(request);
            }
            @Override public void start(Listener<S> listener,Metadata headers){
                super.start(new SimpleForwardingClientCallListener<>(listener){
                    @Override public void onMessage(S message){
                        var cut=selected;var original=submitted;
                        if(cut!=null && message instanceof SourceAuthorityMutationResponse result && result.hasReceipt()){
                            var ack=result.getReceipt();
                            var sha=Sha256Digests.sha256();
                            sha.update("PANGROVA-META-COMPACTION-PAGE-V17\0".getBytes(StandardCharsets.US_ASCII));
                            sha.update(original.getCompactionPage().getCanonicalOriginalBody().asReadOnlyByteBuffer());
                            if(ack.getAppliedRevision()<=0 || !ack.getOperationId().equals(original.getOperationId())
                                    || !ack.getIntentSha256().equals(original.getIntentSha256())
                                    || !ack.getOriginalDeadline().equals(original.getAbsoluteDeadline()) || !ack.hasCompactionPageSha256()
                                    || !ByteString.copyFrom(sha.digest()).equals(ack.getCompactionPageSha256())) {
                                throw new AssertionError("Foreign Paimon unsubmitted-maintenance Meta receipt");
                            }
                            try {
                                var real=new Cut(cut.table(),cut.run(),cut.originalEpoch(),cut.originalFingerprint(),cut.snapshot(),
                                        HexFormat.of().formatHex(ack.getCompactionPageSha256().toByteArray()),cut.incarnation(),
                                        cut.executionFence(),cut.successorEpoch(),cut.successorAttempt(),cut.pid());
                                if(cut.successorEpoch()==0){
                                    marker("begin-held",real.lines());hold("hold-begin");
                                }else{
                                    marker("failed-"+real.executionFence(),real.lines());
                                    marker("failed-cut",real.lines());
                                }
                            }catch(IOException failure){throw new UncheckedIOException(failure);}
                        }
                        super.onMessage(message);
                    }
                },headers);
            }
        };
    }
    private void marker(String name,List<String> values)throws IOException{
        var tmp=Files.createTempFile(directory,"failed-run-",".part");
        Files.write(tmp,values);
        Files.move(tmp,directory.resolve(name),StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
    }
    private void hold(String flag)throws IOException{
        long start=System.nanoTime();
        while(Files.isRegularFile(directory.resolve(flag)) && System.nanoTime()-start<Duration.ofMinutes(3).toNanos()){
            try{Thread.sleep(20);}catch(InterruptedException e){Thread.currentThread().interrupt();throw new IOException("Interrupted original cut",e);}
        }
        throw new IOException("Predecessor at original cut may not resume its SDK or retire after being replaced");
    }
    private Cut cut(SourceAuthorityMutationRequest original)throws IOException{
        var body=original.getCompactionPage();
        if(body.getSchemaVersion()!=1 || body.getKind()!=SourceIntentKind.SOURCE_INTENT_KIND_COMPACTION_PAGE_VALUE
                || body.getCanonicalOriginalBody().size()>65536)return null;
        try(var in=new DataInputStream(body.getCanonicalOriginalBody().newInput())){
            var execution=text(in);text(in);var incarnation=text(in);long fence=in.readLong();in.skipNBytes(32);
            var enrolled=in.readLong();int action=in.readUnsignedByte();
            if(action!=5 && action!=9)return null;
            if(action==5 && (in.readBoolean() || in.readBoolean()))return null;
            var table=uuid(in);var run=uuid(in);long epoch=in.readLong(),ordinal=in.readLong();
            if(ordinal!=0 || !execution.equals(run.toString()) || epoch<=0 || fence<=0 || enrolled<=0)return null;
            long snapshot;String fingerprint;long next=0;UUID attempt=NONE;
            if(action==5){
                if(in.readUnsignedByte()!=2 || in.readUnsignedByte()!=1)return null; // WRITING parent, not group.
                for(int i=0;i<7;i++)text(in);in.skipNBytes(3*8);snapshot=in.readLong();
                digest(in);fingerprint=digest(in);digest(in);
                if(in.readUnsignedByte()!=0 || !Files.isRegularFile(directory.resolve("hold-begin")))return null;
            }else{
                fingerprint=digest(in);snapshot=in.readLong();
                if(in.readUnsignedByte()!=7 || !in.readBoolean())return null;
                next=in.readLong();attempt=uuid(in);
                if(next<=epoch || attempt.equals(NONE))throw new IOException("Invalid Paimon unsubmitted successor");
            }
            if(in.read()!=-1 || !Files.readAllLines(directory.resolve("fail-target")).equals(List.of(table.toString(),Long.toString(snapshot))))return null;
            return new Cut(table,run,epoch,fingerprint,snapshot,"unconfirmed",incarnation,fence,next,attempt,ProcessHandle.current().pid());
        }
    }
}
