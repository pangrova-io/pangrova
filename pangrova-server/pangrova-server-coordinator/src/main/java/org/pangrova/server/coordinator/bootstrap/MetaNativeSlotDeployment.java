package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.filesystem.api.object.*;
import org.pangrova.metastore.client.*;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.Write;
import org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings;
import org.pangrova.server.coordinator.http.endpoint.ManagedNativeSlotResource;
import java.net.URI;
import java.time.*;
import java.util.*;

/** Provisioning selects exactly one role on this process; admission is still made exclusively
 * by the existing signed policy at Meta. No private credentials or routes come from its peer. */
final class MetaNativeSlotDeployment implements AutoCloseable {
    record Settings(boolean writer,ObjectLocation proof,List<ObjectLocation> data,Optional<URI> observer){
        Settings{
            data=List.copyOf(data);Objects.requireNonNull(proof);Objects.requireNonNull(observer);
            if(writer!=observer.isPresent()||writer!=data.isEmpty()||data.size()>8
                    ||data.stream().map(ObjectLocation::revisionScopeSha256).distinct().count()!=data.size()
                    ||data.stream().anyMatch(v->v.revisionScopeSha256().equals(proof.revisionScopeSha256())))throw invalid();
        }
        static Optional<Settings> from(PangrovaConfiguration c){
            var config=c.toMap();var role=config.get("meta.native-slot-peer.role");
            boolean write=config.keySet().stream().anyMatch(k->k.startsWith("meta.native-proof-writer.storage."));
            var url=config.get("meta.native-slot-peer.observer-url");var alias=config.get("meta.native-slot-peer.data-aliases");
            if(role==null){if(write||url!=null||alias!=null)throw invalid();return Optional.empty();}
            if(role.equals("writer")&&write&&url!=null&&alias==null){
                return Optional.of(new Settings(true,MetaPrivateObjectRouteSettings.read(c,MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_WRITER),List.of(),Optional.of(URI.create(url))));
            }
            if(role.equals("observer")&&!write&&url==null&&alias!=null&&!alias.isBlank()){
                var names=List.of(alias.split(",",-1));
                if(names.isEmpty()||names.size()>8||new HashSet<>(names).size()!=names.size())throw invalid();
                return Optional.of(new Settings(false,MetaPrivateObjectRouteSettings.read(c,MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_READER),
                        names.stream().map(a->MetaPrivateObjectRouteSettings.readNativeFreshObserverData(c,a)).toList(),Optional.empty()));
            }
            throw invalid();
        }
        @Override public String toString(){return "NativeSlotSettings[redacted]";}
    }
    private final java.util.function.Supplier<org.pangrova.coordinator.metadata.PluginConnectorHandleFactory> plugins;
    private final CoordinatorMetaRuntime runtime;private final MetaNativeOriginalSlots.Store proof;
    private final List<MetaNativeOriginalSlots.Store> data;private final Optional<MetaNativeSlotPeer> peer;
    private final ArrayList<ObjectStoreAccessorProvider> owners=new ArrayList<>();
    MetaNativeSlotDeployment(Settings cfg,CoordinatorMetaRuntime runtime,ShuffleTlsConfig tls,String bearer){this(cfg,runtime,tls,bearer,()->null);}
    MetaNativeSlotDeployment(Settings cfg,CoordinatorMetaRuntime runtime,ShuffleTlsConfig tls,String bearer,
            java.util.function.Supplier<org.pangrova.coordinator.metadata.PluginConnectorHandleFactory> plugins){
        this.plugins=Objects.requireNonNull(plugins);
        this.runtime=Objects.requireNonNull(runtime);
        Objects.requireNonNull(tls);
        peer=cfg.observer.map(u->new MetaNativeSlotPeer(u,tls,bearer));
        try{proof=open(cfg.proof);data=cfg.data.stream().map(this::open).toList();}
        catch(RuntimeException|Error e){try{close();}catch(RuntimeException close){e.addSuppressed(close);}throw e;}
    }
    private MetaNativeOriginalSlots.Store open(ObjectLocation l){
        var owner=ObjectStoreProviders.openExplicit(l.profile());owners.add(owner);return new MetaNativeOriginalSlots.Store(l,owner.accessor(l.profile()));
    }
    MetaNativeOriginalSlots writer(Write write,ByteString admission,Instant end,MetaCallDeadline flow,Runnable live){
        runtime.requireLive();return new MetaNativeOriginalSlots(write,admission,runtime.sourcePublicationAuthority(),
                runtime.metadataScope().nativeSlots(),proof,peer.orElseThrow(()->new SecurityException("No original native writer role")),end,flow,live);
    }
    Optional<ManagedNativeSlotResource.Verify> observer(){
        if(peer.isPresent())return Optional.empty();
        return Optional.of(new ManagedNativeSlotResource.Verify(){
            @Override public void sdk(String writer,org.pangrova.metastore.client.ManagedNativeSlotLocator locator,java.io.DataInputStream elected)throws java.io.IOException{
                var cap=Duration.ofMinutes(2);var max=MetaCallDeadline.absoluteAfter(cap);var end=locator.deadline().isBefore(max)?locator.deadline():max;
                var flow=MetaCallDeadline.start(end,cap);runtime.requireConfirmedReady(flow);
                MetaNativeSdkObserver.verify(locator,writer,elected,runtime,proof,data,plugins.get(),end,flow);
            }
            @Override public void verify(String writer,org.pangrova.metastore.client.ManagedNativeSlotLocator locator)throws java.io.IOException{
            var cap=Duration.ofSeconds(20);var end=locator.deadline();var bounded=MetaCallDeadline.absoluteAfter(cap);if(end.isAfter(bounded))end=bounded;
            var flow=MetaCallDeadline.start(end,cap);runtime.requireConfirmedReady(flow);
            MetaNativeOriginalSlots.verify(locator.write(),locator.admission(),locator.sdk(),runtime.sourcePublicationAuthority(),runtime.metadataScope().nativeSlots(),
                    proof,data,writer,locator.checkpoint(),locator.archive(),end,flow,()->{runtime.requireLive();flow.requireLive();});
            }
        });
    }
    @Override public void close(){
        RuntimeException failure=null;for(var c:owners){try{c.close();}catch(RuntimeException e){if(failure==null)failure=e;else failure.addSuppressed(e);}}
        owners.clear();if(failure!=null)throw failure;
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Explicit independent managed native proof role and routes are required");}
}
