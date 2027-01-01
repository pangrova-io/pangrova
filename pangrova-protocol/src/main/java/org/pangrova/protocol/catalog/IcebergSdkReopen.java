package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Independent read-only verifier input. Contains no SQL, authorization receipt, catalog credentials, or write capability. */
public final class IcebergSdkReopen {
    public static final int MAX_FRAGMENTS_BYTES=64*1024*1024;
    public static final int MAX_BINDING_BYTES=4*1024*1024;
    private IcebergSdkReopen(){}
    public record Elected(ByteString binding,List<ByteString> fragments){
        public Elected{
            Objects.requireNonNull(binding);fragments=List.copyOf(fragments);
            if(binding.isEmpty()||binding.size()>MAX_BINDING_BYTES||fragments.isEmpty()||fragments.size()>IcebergCatalogPublication.MAX_MEMBERS)
                throw invalid();
            long total=0;for(var f:fragments){if(f.isEmpty()||(total+=f.size())>MAX_FRAGMENTS_BYTES)throw invalid();}
        }
        public void require(String bindingHash,String electedHash){
            if(!hash(binding).equals(bindingHash))throw invalid();
            var h=Sha256Digests.sha256();h.update("PANGROVA-META-ORIGINAL-ELECTED-FRAGMENTS-V17\0".getBytes(StandardCharsets.US_ASCII));
            h.update(ByteBuffer.allocate(4).putInt(fragments.size()).array());
            fragments.stream().map(IcebergSdkReopen::hash).sorted().map(HexFormat.of()::parseHex).forEach(h::update);
            if(!HexFormat.of().formatHex(h.digest()).equals(electedHash))throw invalid();
        }
    }
    private static String hash(ByteString b){var h=Sha256Digests.sha256();for(var s:b.asReadOnlyByteBufferList())h.update(s);return HexFormat.of().formatHex(h.digest());}
    public static String closure(String voteInput,String fragments,String binding,long snapshot,long sequence,long count,String membership,String metadata){
        var h=Sha256Digests.sha256();h.update("PANGROVA-META-ICEBERG-ORIGINAL-SDK-CLOSURE-V17\0".getBytes(StandardCharsets.US_ASCII));
        for(var sha:List.of(voteInput,fragments,binding,membership,metadata)){
            if(!Sha256Digests.isSha256Hex(sha))throw invalid();h.update(HexFormat.of().parseHex(sha));}
        if(snapshot<=0||sequence<=0||count<1||count>IcebergCatalogPublication.MAX_MEMBERS)throw invalid();
        h.update(ByteBuffer.allocate(24).putLong(snapshot).putLong(sequence).putLong(count).array());
        return HexFormat.of().formatHex(h.digest());
    }
    /** Every origin here is supplied by the same authorized PIM1 selection. The host's callback checks scope and version before and after each actual read. */
    public record Input(CatalogWriteObjectReservation.Plan plan,boolean privateRefresh,String electedHash,String bindingHash,Elected input,
            CatalogObjectMembership.Receipt base, long baseSequence,Map<String,CatalogObjectMembership.Receipt> parent,
            CatalogObjectMembership.Receipt next,Map<String,CatalogObjectMembership.Receipt> selected) {
        public Input{
            input.require(bindingHash,electedHash);
            parent=Map.copyOf(parent);selected=Map.copyOf(selected);
            if(base.uri().equals(next.uri())||!selected.containsKey(next.uri())||!selected.get(next.uri()).equals(next)
                    ||selected.size()>IcebergCatalogPublication.MAX_MEMBERS||selected.containsKey(base.uri())||
                    parent.size()>IcebergCatalogPublication.MAX_MEMBERS||parent.containsKey(next.uri())
                    ||(plan.baseSnapshot()==-1)!=(baseSequence==0)||(baseSequence==0)!=parent.isEmpty()
                    ||!parent.isEmpty()&&!base.equals(parent.get(base.uri())))throw invalid();
            var provider=plan.provider().name().toLowerCase(Locale.ROOT);var union=new HashMap<String,CatalogObjectMembership.Receipt>(parent);
            for(var m:List.of(parent,selected,Map.of(base.uri(),base))){for(var pair:m.entrySet()){
                var r=pair.getValue();org.pangrova.common.file.StorageObjectScope.object(provider,plan.scope().tableRoot(),r.uri());
                var old=union.putIfAbsent(pair.getKey(),r);
                if(!pair.getKey().equals(r.uri())||!plan.scope().namespaceId().equals(r.namespaceId())||old!=null&&!r.equals(old))throw invalid();
            }}
            if(privateRefresh&&(plan.baseSnapshot()!=-1||!plan.schema().equals("__pangrova_materializations")
                    ||!plan.table().equals(MaterializationTaskContract.candidate(plan.executionId()))||input.fragments().size()!=1))throw invalid();
        }
    }
    @FunctionalInterface public interface Reader {byte[] metadata(CatalogObjectMembership.Receipt exact,long maxBytes)throws IOException;}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid original Iceberg SDK verifier selection");}
}
