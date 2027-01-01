package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ManagedIndexSnapshotRefs;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.IndexRetainedReference;
import org.pangrova.security.api.secret.SecretResolver;
import java.time.Instant;
import java.util.List;

/** The historical Meta receipt cannot replace reading the actual current metadata tag. This class can never remove one. */
final class MetaIndexTagAudit {
    private MetaIndexTagAudit(){}
    static java.util.List<Long> requireExactly(CoordinatorMetaCatalogAuthority.Access access,IndexAuthorityClient.Scope q,
            java.util.List<IndexAuthorityClient.RetainedGeneration> held,CatalogDescriptor catalog,SecretResolver secrets) {
        if(held.isEmpty()||held.size()>64)throw new SecurityException("A bounded known generation set is required");
        var originals=held.stream().map(h->requireTag(access,q,h,catalog,secrets)).toList();
        var first=originals.get(0);
        if(originals.stream().anyMatch(r->!r.table().equals(first.table())||!r.root().equals(first.root())||!r.index().index().equals(first.index().index())
                ||r.currentHead()!=first.currentHead()||!r.currentUri().equals(first.currentUri())||!r.current().equals(first.current())))
            throw new SecurityException("Historical tag observations have different current versions");
        var current=new MetadataReceipt(first.currentUri(),first.current().revision(),first.current().contentSha256());
        var objects=MetaIcebergOriginals.open(catalog.properties(),secrets,access,first.root(),current);
        var owners=originals.stream().map(v->new ManagedIndexSnapshotRefs.Owner(v.table(),v.root(),v.index().index(),v.index().generation(),v.attempt().toString(),v.snapshot())).toList();
        if(!(MetaIcebergOriginals.decoder() instanceof ManagedIndexSnapshotRefs sdk) || !sdk.hasExactlyIndexRefs(owners,objects.primary()))
            throw new SecurityException("Current native tag set does not match the known original index generations");
        for(int k=0;k<held.size();k++){
            access.requireLive();var again=access.runtime().indexAuthority().readRetained(q,originals.get(k).index(),access.deadline(),access.workflow());
            if(!(again instanceof IndexAuthorityClient.RetainedGeneration selected) || !selected.equals(held.get(k)))
                throw new SecurityException("Retained generation changed while checking the complete tag set");
        }
        return originals.stream().map(IndexRetainedReference::snapshot).toList();
    }
    static void requireArtifact(CoordinatorMetaCatalogAuthority.Access access,IndexAuthorityClient.Scope q,
            IndexAuthorityClient.RetainedGeneration held,org.pangrova.metastore.client.IndexPublication.Mapping file,
            CatalogDescriptor catalog,SecretResolver secrets) throws java.io.IOException {
        var tag=requireTag(access,q,held,catalog,secrets);
        if(!held.original().content().files().contains(file)||file.original().isEmpty())throw new SecurityException("Not an original remote scalar artifact");
        var version=file.original().orElseThrow();
        String root=tag.root()+"/indexes";
        var route=CatalogMetadataLocation.managedIceberg(catalog.properties(),secrets,q.tenant(),root,"scalar-index",true);
        var path=route.requireRevisionPath(route.profile().type(),version);
        if(!(root+"/"+path).equals(file.artifact())||file.size()!=version.sizeBytes()
                ||file.size()>org.pangrova.metastore.client.IndexObjectWrite.MAX_BYTES)throw new SecurityException("Wrong index artifact scope");
        try(var provider=org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(route.profile())){
            var accessor=provider.accessor(route.profile());
            var stat=accessor.statRevision(route,version);
            if(!path.equals(stat.path())||stat.size()!=file.size()||!version.versionId().equals(stat.immutableVersionId()))throw new SecurityException("Original artifact version not returned");
            var digest=org.pangrova.filesystem.api.object.ExactObjectRangeTransfer.streamRevisionTo(accessor,route,version,4L*1024*1024,
                    java.io.OutputStream.nullOutputStream(),n->access.requireLive(),n->access.requireLive(),access::requireLive);
            if(!file.checksum().equals(digest))throw new SecurityException("Original index artifact digest mismatch");
        }
        access.requireLive();
    }
    static IndexRetainedReference requireTag(CoordinatorMetaCatalogAuthority.Access access,IndexAuthorityClient.Scope q,
            IndexAuthorityClient.RetainedGeneration held,CatalogDescriptor catalog, SecretResolver secrets) {
        access.requireLive();
        var original=held.reference().orElseThrow();var data=held.original().content();
        if(!q.tenant().equals(access.tenant())||!q.principal().equals(access.principal())||access.revision()!=q.authorizationRevision()
                ||!q.catalog().equals(catalog.name())||!q.incarnation().equals(catalog.incarnationId())||q.catalogRevision()!=catalog.revision()
                ||!original.index().index().equals(data.id())||original.index().generation()!=data.generation()||held.original().active()
                ||original.snapshot()!=data.snapshot().snapshotId()||held.sourceProtectedThrough().filter(d->d.isAfter(Instant.now())).isEmpty())
            throw new SecurityException("Index audit differs from the live scope or original generation");
        if(!(MetaIcebergOriginals.decoder() instanceof ManagedIndexSnapshotRefs sdk))throw new IllegalStateException("No Iceberg reference support");
        var previous=new MetadataReceipt(original.taggedUri(),original.tagged().revision(),original.tagged().contentSha256());
        var current=new MetadataReceipt(original.currentUri(),original.current().revision(),original.current().contentSha256());
        var objects=MetaIcebergOriginals.open(catalog.properties(),secrets,access,original.root(),current);
        var owner=new ManagedIndexSnapshotRefs.Owner(original.table(),original.root(),data.id(),data.generation(),original.attempt().toString(),original.snapshot());
        var versions=previous.equals(current)?List.of(current):List.of(previous,current);
        for(var metadata:objects.read(versions))if(!sdk.hasIndexRef(owner,metadata))throw new SecurityException("Original native snapshot tag not present");
        access.requireLive();
        var fresh=access.runtime().indexAuthority().readRetained(q,original.index(),access.deadline(),access.workflow());
        if(!(fresh instanceof IndexAuthorityClient.RetainedGeneration value)||!value.equals(held))throw new SecurityException("Index audit changed during exact provider reads");
        return original;
    }
}
