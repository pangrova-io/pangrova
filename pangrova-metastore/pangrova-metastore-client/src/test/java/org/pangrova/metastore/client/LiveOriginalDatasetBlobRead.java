package org.pangrova.metastore.client;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.metastore.api.MetaRoute;

/** Independent process fixture for one held Dataset source and one original physical Blob read. */
record LiveOriginalDatasetBlobRead(MetaClient client,MetaRoute source,MetaRoute execution) {
    void observe(DataInputStream in,DataOutputStream out)throws IOException {
        String tenant=in.readUTF(),principal=in.readUTF();
        var key=new TrainingDatasetClient.Key(tenant,in.readUTF(),in.readUTF(),in.readUTF(),in.readLong());
        String catalog=in.readUTF(),schema=in.readUTF(),table=in.readUTF(),fingerprint=in.readUTF(),readId=in.readUTF();
        int phase=-1;String id="";boolean drained=false;
        try {
            require(fingerprint.matches("[0-9a-f]{64}"));
            var limit=Duration.ofSeconds(5);var end=MetaCallDeadline.absoluteAfter(limit);var budget=MetaCallDeadline.start(end,limit);
            var a=client.sourceCatalogAuthority(source);
            var member=(SourceCatalogAuthorityClient.ActiveTenantMembership)a.readTenantMembership(principal,OptionalLong.empty(),end,budget);
            require(tenant.equals(member.tenant()));
            var read=new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT,catalog,schema,table);
            var acl=(SourceCatalogAuthorityClient.VerifiedCatalogAcl)a.readCatalogAcl(tenant,principal,Optional.of(read),
                    OptionalLong.of(member.authorizationRevision()),end,budget);
            require(acl.observation().authorized());
            var api=client.sourcePublicationAuthority(source).trainingDatasets();
            var actual=api.find(key,end,budget).orElseThrow();var row=actual.row();
            require(actual.authorizationRevision()==member.authorizationRevision() && row.key().equals(key) && row.principal().equals(principal));
            var holds=row.holds().stream().filter(v->v.source().equals(catalog+"."+schema+"."+table)).toList();require(holds.size()==1);
            var held=holds.get(0);var provenance=held.lance().orElseThrow();
            require(held.phase()==TrainingDatasetClient.Phase.PINNED && provenance.snapshot()>0
                    && HexFormat.of().formatHex(provenance.membership().toByteArray()).equals(fingerprint));
            var matches=row.control().reads().stream().filter(l->l.principal().equals(principal)
                    && (readId.isEmpty() ? l.status()==0 || l.status()==1 : l.id().equals(readId))).toList();
            require(matches.size()==1);var lease=matches.get(0);
            var exact=api.findRead(lease.id(),end,budget).orElseThrow();
            require(exact.authorizationRevision()==actual.authorizationRevision() && exact.revision()==actual.revision() && exact.row().equals(row));
            require(!lease.request().isEmpty() && lease.request().size()<=65536
                    && !row.control().records().isEmpty() && row.control().records().size()<=262144);
            var original=CanonicalJsonMapper.readTree(lease.request().toStringUtf8());
            var ledger=CanonicalJsonMapper.readTree(row.control().records().toStringUtf8());var k=original.required("key");var i=k.required("id");
            require(original.required("readId").textValue().equals(lease.id())
                    && original.required("principal").textValue().equals(principal) && original.required("ownerId").textValue().equals(lease.owner())
                    && original.required("ownerIncarnation").textValue().equals(lease.incarnation()) && original.required("fence").longValue()==lease.fence()
                    && original.required("manifest").textValue().equals(ledger.required("snapshot").required("manifestSha256").textValue())
                    && k.required("version").longValue()==key.version() && i.required("tenantId").textValue().equals(tenant)
                    && i.required("catalogName").textValue().equals(key.catalog()) && i.required("schemaName").textValue().equals(key.schema())
                    && i.required("datasetName").textValue().equals(key.dataset())
                    && original.required("columns").isArray() && original.required("columns").size()==1
                    && "payload".equals(original.required("columns").get(0).textValue()));
            var anchor=client.readCurrentExecutionAnchor(execution,lease.id(),end,OptionalLong.empty());
            if(lease.status()==3)require(exact.retired() && anchor.isEmpty() && !exact.readAuthorized());
            else {
                require(!exact.retired() && anchor.isPresent());var owner=anchor.orElseThrow();
                require(owner.ownerId().equals(lease.owner()) && owner.ownerIncarnation().equals(lease.incarnation())
                        && owner.fencingToken()==lease.fence());
            }
            require(api.findRead(lease.id(),end,budget).filter(exact::equals).isPresent());
            member.requireLive();acl.requireLive();budget.requireLive();
            id=lease.id();phase=lease.status();drained=phase==3;
        } catch(RuntimeException|IOException unavailable){out.writeBoolean(false);return;}
        out.writeBoolean(true);out.writeUTF(id);out.writeByte(phase);out.writeBoolean(drained);
    }
    private static void require(boolean ok){if(!ok)throw new IllegalStateException("Original Dataset Blob read changed");}
}
