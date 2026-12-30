package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceExchange;
import org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceResource;
import java.time.Duration;

/** The observer obtains the files and identities from Meta, not from the request or from the writer's storage client. */
record MetaIndexSnapshotObserver(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection catalogs,
        SecretResolver secrets) implements IndexSnapshotReferenceResource.Original {
    @Override public IndexSnapshotReferenceExchange.Confirmation verify(String writerLeaf,IndexSnapshotReferenceExchange.Known request) {
        var q=request.scope();var max=Duration.ofSeconds(20);
        var until=MetaCallDeadline.absoluteAfter(max);var budget=MetaCallDeadline.start(until,max);
        var runtime=authority.indexWorkRuntime();runtime.requireConfirmedReady(budget);
        // This exact read cannot enumerate candidates. Meta verifies this process's independently enrolled observer identity.
        var observed=runtime.indexAuthority().readReference(q,request.generation(),request.attempt(),true,request.started(),until,budget).orElseThrow();
        if(!writerLeaf.equals(observed.writer().certificate())||writerLeaf.equals(observed.observer().certificate()))
            throw new SecurityException("Caller is not the original writer");
        var access=authority.compactionAccess(q.tenant(),q.principal(),q.catalog(),q.schema(),q.table());
        if(access.runtime()!=runtime || access.revision()!=q.authorizationRevision() ||!access.principal().equals(q.principal()))
            throw new SecurityException("Observer authorization changed");
        var selected=access.catalog(q.catalog()).filter(v->v.incarnationId().equals(q.incarnation())&&v.revision()==q.catalogRevision()).orElseThrow();
        catalogs.requireCurrent(q.tenant(),java.util.List.of(selected));
        var descriptor=catalogs.getCatalogDescriptor(q.catalog()).filter(selected::matches).filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow();
        var verified=MetaIndexSnapshotRefTransfer.verify(access,q,request.generation(),request.attempt(),true,request.started(),descriptor,secrets,until,budget);
        if(!verified.observation().equals(observed))throw new SecurityException("Original snapshot reference changed");
        return new IndexSnapshotReferenceExchange.Confirmation(verified.revision(),observed.originalSha256());
    }
}
