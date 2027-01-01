package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ManagedIndexSnapshotRefs;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.filesystem.api.object.*;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.api.ImmutableRootRef.*;
import org.pangrova.metastore.client.*;
import org.pangrova.security.api.secret.SecretResolver;
import java.io.*;
import java.time.*;
import java.util.*;

/** The enrolled writer performs only a create-only write. Neither it nor a successful ACK can move the catalog head. */
final class MetaIndexSnapshotRefTransfer {
    private MetaIndexSnapshotRefTransfer(){}
    record Acknowledged(IndexAuthorityClient.Generation id,UUID attempt,long startedAt,long acknowledgedAt,IndexSnapshotReference draft, IndexReferenceObservation.Base base, IndexReferenceObservation actual){}
    static Optional<Acknowledged> attach(MetaScalarOriginal source,IndexAuthorityClient.Directory directory,IndexAuthorityClient.Generation index,
            UUID attempt,long claim,long pin,MetaIndexBuildClaims.Selected writer,CatalogDescriptor catalog,SecretResolver secrets,
            Instant deadline,MetaCallDeadline budget)throws IOException{
        var input=source.input();var scope=directory.scope();String root=input.table().location();
        if(!catalog.name().equals(scope.catalog())||catalog.revision()!=scope.catalogRevision()
                ||!catalog.incarnationId().equals(scope.incarnation())||!input.uuid().equals(directory.tableUuid())
                ||!directory.rows().stream().anyMatch(r->r.id().equals(index.index())&&r.generation()==index.generation()
                     &&r.definition().snapshot().equals(input.snapshot())))throw new SecurityException("Index declaration or source changed");
        var sdk=sdk();source.requireCurrent();
        var base=source.objects().access().runtime().indexAuthority().readReferenceBase(scope,index,attempt,claim,pin,deadline,budget).orElseThrow();
        if(!base.table().equals(input.uuid())||!base.root().equals(root)||base.snapshot()!=input.snapshot().snapshotId()
                ||base.head()<input.snapshot().headRevision())throw new SecurityException("Current physical predecessor has different data");
        var before=source.objects().read(List.of(new MetadataReceipt(base.uri(),base.previous().revision(),base.previous().contentSha256()))).get(0);
        var owner=new ManagedIndexSnapshotRefs.Owner(input.uuid(),root,index.index(),index.generation(),attempt.toString(),input.snapshot().snapshotId());
        UUID operation=UUID.randomUUID();var candidate=sdk.prepareIndexRef(owner,before,true,operation);
        if(candidate.isEmpty())return Optional.empty(); // Existing tag is not evidence that this START was published.
        var metadata=candidate.orElseThrow();var route=CatalogMetadataLocation.managedIceberg(catalog.properties(),secrets,scope.tenant(),
                root,org.pangrova.protocol.source.ExactSourceReadContract.ICEBERG_REVISION_PROFILE,true);
        if(!metadata.uri().startsWith(source.objects().directory()+"metadata/"))throw new SecurityException("Wrong metadata scope");
        try(var provider=ObjectStoreProviders.openExplicit(route.profile())){
            var path=metadata.uri().substring(source.objects().directory().length());byte[] body=metadata.bytes();
            var physical=new MetaSourceObjects(route,provider);var prepared=physical.prepare(path,body,Sha256Digests.sha256Hex(body),
                    Math.toIntExact(IndexSnapshotReference.MAX_BYTES));
            var draft=new IndexSnapshotReference(true,operation,input.uuid(),root,claim,pin,scope.authorizationRevision(),scope.catalogRevision(),
                    base.head(),input.snapshot().snapshotId(),before.receipt().uri(),new ObjectRef(before.receipt().revision(),before.receipt().sha256()),
                    metadata.uri(),new ObjectTarget(prepared.target(),prepared.digest()));
            source.requireCurrent();var start=writer.client().startReference(writer.enrollment(),index.index(),index.generation(),attempt,draft,deadline,budget);
            if(!start.accepted()||start.revision()<=Math.max(claim,pin))throw new IOException("Original START was not awarded");
            source.requireCurrent();
            var original=ReservedObjectTransfer.putOriginal(provider.accessor(route.profile()),route,path,prepared.target(),
                    new ByteArrayInputStream(body),"application/json",Duration.ofNanos(budget.remainingNanos()));
            var acknowledged=new ObjectRef(original,prepared.digest());draft.target().requireMatches(acknowledged,IndexSnapshotReference.MAX_BYTES);
            var recovery=MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5));
            var receipt=writer.client().acknowledgeReference(writer.enrollment(),index.index(),index.generation(),attempt,draft,start.revision(),acknowledged,
                    recovery,MetaCallDeadline.start(recovery,Duration.ofSeconds(5)));
            if(!receipt.accepted()||receipt.revision()<=start.revision())throw new IOException("Original immutable acknowledgement not durably recorded");
            var observed=IndexReferenceObservation.acknowledged(index,attempt,writer.enrollment(),draft,start.revision(),receipt.revision(),acknowledged,base);
            return Optional.of(new Acknowledged(index,attempt,start.revision(),receipt.revision(),draft,base,observed));
        }
    }

    /** Runs in the separately enrolled process. Both byte streams come from exact version GET, never a URI HEAD, cache or writer payload. */
    record Verified(IndexReferenceObservation observation,long revision){}
    static Verified verify(CoordinatorMetaCatalogAuthority.Access access,IndexAuthorityClient.Scope scope,IndexAuthorityClient.Generation index,
            UUID attempt,boolean attach,long started,CatalogDescriptor catalog,SecretResolver secrets,Instant deadline,MetaCallDeadline budget){
        if(!catalog.name().equals(scope.catalog())||!access.tenant().equals(scope.tenant())||catalog.revision()!=scope.catalogRevision()
                ||!catalog.incarnationId().equals(scope.incarnation()))throw new SecurityException("Wrong native observation scope");
        var rt=access.runtime();var client=rt.indexAuthority();var first=client.readReferenceStatus(scope,index,attempt,attach,started,deadline,budget).orElseThrow();
        var observation=first.original();
        var d=observation.draft();var enroll=rt.readCoordinatorEnrollment(deadline);
        var before=new MetadataReceipt(d.previousUri(),d.previous().revision(),d.previous().contentSha256());
        var after=new MetadataReceipt(d.targetUri(),observation.original().revision(),observation.original().contentSha256());
        var objects=MetaIcebergOriginals.open(catalog.properties(),secrets,access,d.root(),before);
        var witness=new ManagedIndexSnapshotRefs.Owner(d.tableUuid(),d.root(),index.index(),index.generation(),attempt.toString(),d.snapshot());
        var original=objects.primary();access.requireLive();var successor=objects.read(List.of(after)).get(0);
        sdk().verifyIndexRef(witness,original,successor,attach);
        var status=client.readReferenceStatus(scope,index,attempt,attach,started,deadline,budget).orElseThrow();
        var actual=status.original();
        if(!observation.equals(actual))throw new SecurityException("Index reference or observer changed while decoding");
        access.requireLive();if(status.verifiedAt().isPresent())return new Verified(actual,status.verifiedAt().getAsLong());
        var verified=rt.indexBuilds().verifyReference(enroll,actual,deadline,budget);
        if(!verified.accepted()||verified.revision()<=actual.acknowledgedAt())throw new SecurityException("Independent native report not accepted");
        return new Verified(actual,verified.revision());
    }
    /** Back on the original writer. One existing managed catalog CAS, not an update through a second provider catalog. */
    static ManagedIcebergCatalogAuthorityClient.Receipt publish(CoordinatorMetaCatalogAuthority.Access access,
            IndexAuthorityClient.Scope scope,Acknowledged start,Verified verifier,Instant deadline,MetaCallDeadline budget){
        var o=verifier.observation();var d=o.draft();access.requireLive();
        if(!scope.tenant().equals(access.tenant())||!scope.principal().equals(access.principal())
                || !o.index().equals(start.id())||!o.attempt().equals(start.attempt())||!start.draft().equals(d)
                ||start.startedAt()!=o.startedAt()||start.acknowledgedAt()!=o.acknowledgedAt()
                ||scope.authorizationRevision()!=d.authorizationRevision()||scope.catalogRevision()!=d.catalogRevision()) {
            throw new SecurityException("Foreign independent observation for the native index reference");
        }
        var catalog=access.runtime().managedIcebergCatalogAuthority();
        var intent=catalog.intent(scope.tenant(),scope.principal(),scope.catalog(),scope.incarnation(),scope.catalogRevision(),
                new ManagedIcebergCatalogIntentCodec.IndexReference(scope.schema(),scope.table(),o,verifier.revision()));
        var value=catalog.mutate(intent,deadline,budget);
        if(!(value instanceof ManagedIcebergCatalogAuthorityClient.Committed success))
            throw new SecurityException("The single managed catalog pointer CAS was not confirmed");
        return success.receipt();
    }
    private static ManagedIndexSnapshotRefs sdk(){
        if(MetaIcebergOriginals.decoder() instanceof ManagedIndexSnapshotRefs refs)return refs;
        throw new IllegalStateException("Managed Iceberg connector lacks official snapshot reference support");
    }
}
