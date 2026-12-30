// SPDX-License-Identifier: Apache-2.0
package org.pangrova.testing.integration.e2e.speculation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.server.bootstrap.IcebergMembershipArchiveReader;
import org.pangrova.server.bootstrap.MetaPrivateObjectRouteSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.YamlConfigLoader;

/** Keyed original observations from the independent process and its separately provisioned proof reader. */
final class IndependentRetainedIcebergOriginals {
    record Prepared(SourceCatalogDeclaration declaration,UUID controlTableId,long headRevision,IcebergOriginalWriteParent parent,
                    Map<String,RetainedIcebergSnapshot.Member> members) {
        Prepared {members=Map.copyOf(members);}
    }
    private final IndependentLocalProcesses processes;
    private final SourceCatalogDeclaration catalog;
    private static final String SCHEMA="db",TABLE="docs";
    IndependentRetainedIcebergOriginals(IndependentLocalProcesses processes,SourceCatalogDeclaration catalog){
        this.processes=processes;this.catalog=catalog;
    }
    Prepared current()throws Exception{
        var a=processes.stageAuthority();var d=catalog.deployment();
        var p=a.meta().findIcebergCatalogPointer(a.coordinator(),d.catalog(),SCHEMA,TABLE)
                .orElseThrow(()->new IllegalStateException("No original accepted Iceberg table"));
        if(!p.deployment().equals(d))throw new IOException("Different original catalog incarnation");
        long snapshot=-1;
        if(p.headRevision()!=1){
            var view=a.meta().iceberg(a.coordinator(),d.catalog(),SCHEMA,TABLE);
            if(!view.deployment().equals(d)||!view.table().equals(p.table())||view.revision()!=p.headRevision()
                    ||!view.root().equals(p.root())||!view.metadata().uri().equals(p.metadataUri())||view.snapshot()<=0)
                throw new IOException("Current catalog and snapshot do not identify the same original");
            snapshot=view.snapshot();
        }
        var value=read(p.table(),p.headRevision(),snapshot);
        if(!value.parent().identity().tableRoot().equals(p.root())||!value.parent().metadata().uri().equals(p.metadataUri()))
            throw new IOException("Current SDK origin and catalog pointer differ");
        return value;
    }
    Prepared retained(Prepared original)throws Exception{
        if(!original.declaration().deployment().equals(catalog.deployment()))throw new IOException("Foreign original catalog");
        // Only the exact keys are reused. Reopen the authentic historical journal and archive again.
        return read(original.controlTableId(),original.headRevision(),original.parent().identity().snapshot());
    }
    private Prepared read(UUID id,long head,long snapshot)throws Exception{
        var a=processes.stageAuthority();var d=catalog.deployment();
        var origin=a.meta().retainedIcebergOriginal(a.coordinator(),d,SCHEMA,TABLE,id,head,snapshot);
        var scope=new CatalogObjectMembership.Scope(origin.metadata().scopeSha256(),origin.tableRoot());
        var metadata=new CatalogObjectMembership.ExactReceipt(origin.metadataUri(),origin.metadata(),origin.metadataSha256());
        var selected=new HashMap<String,RetainedIcebergSnapshot.Member>();
        String digest;
        if(snapshot==-1){
            var only=metadata.toMembershipReceipt(scope);
            digest=CatalogObjectMembership.retained(scope,List.of(only).iterator()).digest(scope);
            selected.put(metadata.uri(),new RetainedIcebergSnapshot.Member(metadata.revision(),metadata.sha256()));
        }else{
            var evidence=origin.nativeEvidence().orElseThrow();
            // The observer's own deployment configuration, never the data writer, business OSS fixture,
            // source-frame or query journal credentials. Namespace/provider/scope must match the signed cut.
            var config=System.getProperty("pangrova.e2e.iceberg.native-proof-reader-config");
            if(config==null||config.isBlank())throw new IllegalStateException("Original independent native proof reader is not provisioned");
            var cfg=PangrovaConfiguration.fromYaml(YamlConfigLoader.load(java.nio.file.Path.of(config)));
            var route=MetaPrivateObjectRouteSettings.read(cfg,MetaPrivateObjectRouteSettings.Purpose.NATIVE_PROOF_READER);
            var flow=MetaCallDeadline.start(origin.expiresAt(),Duration.ofSeconds(5));
            Runnable recheck=()->{try{
                var renewed=a.meta().retainedIcebergOriginal(a.coordinator(),d,SCHEMA,TABLE,id,head,snapshot);
                if(!renewed.projection().equals(origin.projection()))throw new SecurityException("Retained native membership changed");
                flow.limit(renewed.expiresAt());flow.requireLive();
            }catch(IOException e){throw new UncheckedIOException(e);}};
            try(var store=ObjectStoreProviders.openExplicit(route.profile())){
                var rows=new IcebergMembershipArchiveReader(route,store,2L<<20).original(evidence,origin.sequence(),recheck,flow);
                if(rows.isEmpty()||rows.size()>128)throw new IOException("Unbounded original Iceberg SDK roster");
                for(var entry:rows.entrySet()){
                    var r=entry.getValue();var uri=URI.create(r.uri());
                    var revision=new ExactObjectRevision(metadata.revision().provider(),r.namespaceId(),uri.getRawPath().substring(1),r.version(),r.bytes());
                    if(!entry.getKey().equals(r.uri())||!revision.matchesLocation(r.uri(),r.bytes())||!r.namespaceId().equals(scope.namespaceId())
                       ||selected.put(r.uri(),new RetainedIcebergSnapshot.Member(revision,r.sha256()))!=null)throw new IOException("Foreign original Iceberg member");
                }
                if(!new RetainedIcebergSnapshot.Member(metadata.revision(),metadata.sha256()).equals(selected.get(metadata.uri())))
                    throw new IOException("Exact metadata is not part of its own published membership");
                digest=evidence.originalMembershipDigest();recheck.run();
            }
        }
        var parent=new IcebergOriginalWriteParent(new IcebergOriginalWriteParent.Identity(id,scope.tableRoot(),metadata.uri(),
                snapshot,origin.sequence(),digest),metadata);
        return new Prepared(catalog,id,head,parent,selected);
    }
}
