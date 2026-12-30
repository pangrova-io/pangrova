package org.pangrova.testing.integration.e2e.speculation;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import org.pangrova.protocol.catalog.PaimonInsertRoster;
import org.pangrova.protocol.meta.v1.ReadTaskWindowRequest;
import org.pangrova.protocol.meta.v1.ReadTaskWindowResponse;
import org.pangrova.protocol.meta.v1.TaskWindowAttemptState;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowMutationResponse;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.atomic.AtomicBoolean;

/** Observe real Rust window receipts and hold the second original request strictly before transport. */
public final class PaimonWriterRosterFixtureMain {
    static final String DIRECTORY="pangrova.test.paimon-writer-roster";
    private PaimonWriterRosterFixtureMain(){}
    public static void main(String[] args)throws Exception{
        var dir=Path.of(System.getProperty(DIRECTORY)).toRealPath();
        ProcessMutationFaults.install(new ClientInterceptor(){
            private final AtomicBoolean held=new AtomicBoolean();
            @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> method,CallOptions options,Channel channel){
                return new SimpleForwardingClientCall<>(channel.newCall(method,options)){
                    private volatile boolean read,first;
                    @Override public void start(Listener<S> listener,Metadata headers){
                        super.start(new SimpleForwardingClientCallListener<>(listener){
                            @Override public void onMessage(S msg){
                                if(read && msg instanceof ReadTaskWindowResponse r && r.hasObservation()){
                                    var v=r.getObservation();
                                    if(v.getWindowId().equals(PaimonInsertRoster.WINDOW)&&v.getSlotsReserved()==v.getExpectedSlots()
                                            && v.getSlotsList().stream().allMatch(s->s.getState()==TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_RESERVED))save("ready.pb",v.toByteArray());
                                }
                                if(first && msg instanceof TaskWindowMutationResponse r && r.hasReceipt()
                                        && r.getReceipt().hasReserved())save("first.pb",r.getReceipt().toByteArray());
                                super.onMessage(msg);
                            }
                        },headers);
                    }
                    @Override public void sendMessage(Q msg){
                        if(msg instanceof ReadTaskWindowRequest r && r.getWindowId().equals(PaimonInsertRoster.WINDOW))read=true;
                        if(msg instanceof TaskWindowMutationRequest m && m.getWindowId().equals(PaimonInsertRoster.WINDOW) && m.hasReserve()){
                            first=m.getReserve().getSlotIndex()==0;
                            if(m.getReserve().getSlotIndex()==1 && Files.exists(dir.resolve("armed")) && held.compareAndSet(false,true)){
                                save("before-second.pb",m.toByteArray());
                                long end=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(3);
                                try{
                                    while(Files.exists(dir.resolve("armed"))&&System.nanoTime()<end)Thread.sleep(2);
                                    if(Files.exists(dir.resolve("armed")))throw new IllegalStateException("Unreleased original Paimon reserve");
                                }catch(InterruptedException e){Thread.currentThread().interrupt();throw new IllegalStateException(e);}
                            }
                        }
                        super.sendMessage(msg);
                    }
                    private void save(String name,byte[] data){
                        try{
                            var tmp=Files.createTempFile(dir,"observed-",".tmp");Files.write(tmp,data);
                            Files.move(tmp,dir.resolve(name),StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
                        }catch(IOException e){throw new UncheckedIOException(e);}
                    }
                };
            }
        });
        PangrovaCoordinatorMain.main(args);
    }
}
