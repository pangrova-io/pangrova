package org.pangrova.metastore.client;

import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/** Test observation of a known signed DROP. A read cannot start, finish, or grant physical reclamation. */
final class LiveSealedTextIndex {
    private LiveSealedTextIndex() {}
    static void read(MetaClient client,MetaRoute route,CurrentCoordinatorEnrollment holder,DataInputStream in,
            DataOutputStream out,Instant end,MetaCallDeadline budget)throws IOException{
        String tenant=in.readUTF(),principal=in.readUTF(),catalog=in.readUTF(),schema=in.readUTF(),table=in.readUTF(),incarnation=in.readUTF();
        long catalogRevision=in.readLong();var uuid=UUID.fromString(in.readUTF());var index=UUID.fromString(in.readUTF());
        int gen=in.readInt();String hash=in.readUTF(),manifest=in.readUTF(),job=in.readUTF();int total=in.readUnsignedShort();
        if(total<2||total>64)throw new IOException("Invalid original BM25 rank roster");
        var query=new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT,catalog,schema,table);
        var observed=client.sourceCatalogAuthority(route).readCatalogAcl(tenant,principal,Optional.of(query),OptionalLong.empty(),end,budget);
        if(!(observed instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl acl)||!acl.observation().authorized()
                ||!acl.observation().canAlterAllTables(catalog,schema))throw new IOException("Original index audit is not authorized");
        var dep=acl.observation().findCatalog(catalog).orElseThrow();
        if(!dep.incarnation().equals(incarnation)||dep.revision()!=catalogRevision)throw new IOException("Original catalog changed");
        var scope=new IndexAuthorityClient.Scope(tenant,principal,acl.observation().authorizationRevision(),catalog,incarnation,catalogRevision,schema,table);
        var ranks=new ArrayList<NativeIndexRetirement.Rank>();
        var api=client.tableMaintenance(route);
        for(int n=0;n<total;n++){
            var result=api.sealedNativeRetirement(holder,scope,uuid,index,gen,hash,manifest,n,end,budget);
            if(result.isEmpty()){if(n!=0)throw new IOException("Sealed original rank disappeared");out.writeBoolean(false);return;}
            var r=result.orElseThrow();if(r.total()!=total||r.rank()!=n||!r.sealed()||!r.job().equals(job)
                    ||!ranks.isEmpty()&&(r.dropRevision()!=ranks.get(0).dropRevision()||r.lastRevision()!=ranks.get(0).lastRevision()
                        ||!r.reportsSha256().equals(ranks.get(0).reportsSha256())))throw new IOException("Nonidentical original DROP evidence");
            ranks.add(r);
        }
        var seen=new java.util.HashSet<java.util.List<String>>();int count=ranks.stream().mapToInt(r->r.slots().size()).sum();
        out.writeBoolean(true);out.writeShort(count);
        for(var rank:ranks)for(var slot:rank.slots()){
            var revision=slot.object().getExactRevision();
            if(!slot.object().hasExactRevision()||revision.getProviderValue()!=1||!seen.add(java.util.List.of(revision.getObjectKey(),revision.getVersionId())))
                throw new IOException("Duplicate or foreign original provider revision");
            out.writeUTF(revision.getObjectKey());out.writeUTF(revision.getVersionId());out.writeUTF(slot.grade().orElseThrow().name());
            out.writeUTF(slot.reason().orElseThrow().name());out.writeUTF(slot.recordedAt().orElseThrow().toString());
        }
    }
}
