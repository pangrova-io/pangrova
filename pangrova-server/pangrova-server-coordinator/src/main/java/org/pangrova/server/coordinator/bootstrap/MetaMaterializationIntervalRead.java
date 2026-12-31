package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.metastore.client.MaterializationAuthorityClient.ActiveGeneration;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.metastore.client.MaterializationIntervalClient;
import org.pangrova.metastore.client.MaterializationIntervalClient.Endpoint;
import org.pangrova.metastore.client.MaterializationIntervalClient.Observation;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.bootstrap.IcebergMembershipArchiveReader;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Exact SDK before/target closure under the original new interval's own durable three-role hold. */
final class MetaMaterializationIntervalRead {
    private MetaMaterializationIntervalRead() {}

    /** Grouped kinds require their exact planned grouping selection; append and
     * partition replacement must never present one. The caller derives the
     * selection from the original query, never from a task or a caller label. */
    static void requireQualifiedMode(ChangeSetMode mode,List<String> groupingColumns){
        if(mode==null)throw denied();
        boolean keyed=mode==ChangeSetMode.AFFECTED_KEY||mode==ChangeSetMode.CDC;
        if(keyed&&(groupingColumns==null||groupingColumns.isEmpty())){
            throw new PangrovaException(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                    "Grouped "+mode+" interval refresh requires directly exposed source grouping columns");
        }
        if(!keyed&&groupingColumns!=null&&!groupingColumns.isEmpty())throw denied();
    }

    /** The derived grouping columns of one original grouped definition. Only
     * plain directly exposed GROUP BY identifiers qualify; anything else fails
     * closed instead of guessing a membership. */
    static List<String> groupingColumns(org.pangrova.parser.api.ast.Query query){
        if(query==null||query.groupBy().isEmpty()||query.groupBy().size()>16
                ||query.having().isPresent()||query.qualify().isPresent())return List.of();
        var names=new java.util.ArrayList<String>(query.groupBy().size());
        for(var item:query.groupBy()){
            if(!(item instanceof org.pangrova.parser.api.ast.GroupByExpression expression)
                    ||!(expression.expression() instanceof org.pangrova.parser.api.ast.Identifier id)
                    ||id.parts().isEmpty())return List.of();
            var parts=id.parts();
            if(!names.add(parts.get(parts.size()-1)))return List.of();
        }
        return List.copyOf(names);
    }

    /** A keyed preparation is signed before the three retained endpoints exist,
     * so its exact membership must already be owned. The installed planner has
     * no pre-preparation grouped owner and refuses instead of signing a label. */
    static void requirePreparableMode(ChangeSetMode mode){
        if(mode==ChangeSetMode.AFFECTED_KEY||mode==ChangeSetMode.CDC){
            throw new PangrovaException(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                    "Grouped "+mode+" interval refresh requires an exact grouped membership owner before preparation");
        }
    }

    /** A keyed interval needs a base-copy predicate over its exact membership;
     * the installed two-role planner only carries an identity partition proof. */
    static void requireInstallableRoles(ChangeSetMode mode){
        if(mode==ChangeSetMode.AFFECTED_KEY||mode==ChangeSetMode.CDC){
            throw new PangrovaException(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                    "Grouped "+mode+" interval refresh requires an exact keyed base-copy role plan");
        }
    }

    record Admitted(Observation original,ActiveGeneration active,ManagedIcebergDeclaration.MaterializationInterval plan,
            ManagedIcebergDeclaration.IntervalEndpoint before,ManagedIcebergDeclaration.IntervalEndpoint target,
            ManagedIcebergDeclaration.IntervalEndpoint base,SourceCatalogDeclaration catalog,Runnable requireCurrent,
            org.pangrova.protocol.catalog.MaterializationGroupedMembership grouped) {
        Admitted {
            if(!active.id().equals(original.request().baseGeneration())||active.revision()>original.request().scope().minimumPublicationRevision()
                    ||!active.physicalTableUuid().equals(original.role(3).tableUuid())
                    ||!active.metadataLocationSha256().equals(org.pangrova.common.crypto.Sha256Digests.sha256Hex(base.primary().receipt().uri()))
                    ||!target.primary().receipt().uri().equals(original.role(1).metadataUri())
                    ||!before.primary().receipt().uri().equals(original.role(2).metadataUri())
                    ||!base.primary().receipt().uri().equals(original.role(3).metadataUri()))throw denied();
            boolean keyed=plan.mode()==ChangeSetMode.AFFECTED_KEY||plan.mode()==ChangeSetMode.CDC;
            if((grouped!=null)!=keyed)throw denied();
        }

        /** Whole immutable base plus only the actual SDK-selected target files. The
         * base predicate is independently proved for replacement intervals. */
        RoleSplits roles(SelectedTableRead selectedBase,SelectedTableRead selectedTarget)throws IOException{
            requireCurrent.run();
            requireInstallableRoles(plan.mode());
            var selectedFiles=switch(plan.mode()){
                case APPEND_ONLY->{if(!plan.removed().isEmpty()||plan.added().isEmpty())throw denied();yield plan.added();}
                case PARTITION_REPLACE->{if(plan.changedPartitions().isEmpty()||plan.replacementFiles().isEmpty())throw denied();yield plan.replacementFiles();}
                default->throw denied();
            };
            var baseFiles=splits(selectedBase,base,original.role(3));
            var targetFiles=splits(selectedTarget,target,original.role(1));
            var actual=targetFiles.stream().map(RoleMember::receipt).collect(java.util.stream.Collectors.toUnmodifiableSet());
            if(actual.size()!=targetFiles.size()||!actual.equals(java.util.Set.copyOf(plan.targetFiles())))throw denied();
            var additions=java.util.Set.copyOf(selectedFiles);
            var added=targetFiles.stream().filter(member->additions.contains(member.receipt())).toList();
            if(added.size()!=additions.size()||baseFiles.isEmpty()||added.isEmpty())throw denied();
            requireCurrent.run();
            return new RoleSplits(baseFiles.stream().map(RoleMember::split).toList(),added.stream().map(RoleMember::split).toList());
        }

        private List<RoleMember> splits(SelectedTableRead selection,ManagedIcebergDeclaration.IntervalEndpoint endpoint,
                Endpoint authority)throws IOException{
            var request=original.request();
            if(!selection.tenant().equals(request.scope().tenant())||!selection.principal().equals(request.scope().principal())
                    ||selection.authorizationRevision()!=request.scope().authorizationRevision()
                    ||!selection.deployment().catalog().equals(authority.table().catalog())
                    ||!selection.deployment().incarnation().equals(request.catalogIncarnation())
                    ||selection.deployment().revision()!=request.catalogRevision()
                    ||!selection.name().catalog().equals(authority.table().catalog())||!selection.name().schema().equals(authority.table().schema())
                    ||!selection.name().table().equals(authority.table().table())
                    ||!selection.identity().formatTableUuid().equals(authority.tableUuid().toString())
                    ||selection.headRevision()!=authority.headRevision()||selection.snapshot()!=authority.snapshot()
                    ||!selection.headSha256().equals(authority.headSha256())||!selection.metadata().equals(endpoint.primary().receipt()))throw denied();
            var output=new java.util.ArrayList<RoleMember>();
            var distinct=new java.util.HashSet<MetadataReceipt>();
            for(var split:MetaIcebergOriginals.decoder().planNativeMaterializationSnapshotFiles(catalog,selection,endpoint.primary(),endpoint.original())){
                var wire=CanonicalConnectorSplit.from(split);
                var revision=ExactSourceReadContract.require(wire);
                String uri=StorageObjectScope.object(revision.provider().name().toLowerCase(Locale.ROOT),authority.root(),wire.getOpaqueLocation());
                var receipt=endpoint.original().member(uri);
                if(!revision.equals(receipt.revision())||!wire.getIcebergExactTableRoot().equals(authority.root())
                        ||wire.getFileDetail().getIceberg().getSnapshotId()!=authority.snapshot()
                        ||wire.getStartOffset()!=0||wire.getLength()!=revision.sizeBytes()||!distinct.add(receipt))throw denied();
                output.add(new RoleMember(receipt,QuerySplit.fromScanMetadata(wire,List.of(wire.getOpaqueLocation()),
                        split.estimatedScanBytes(),split.estimatedScanRows())));
            }
            requireCurrent.run();return List.copyOf(output);
        }
    }
    private record RoleMember(MetadataReceipt receipt,QuerySplit split){}
    record RoleSplits(List<QuerySplit> base,List<QuerySplit> target){
        RoleSplits {base=List.copyOf(base);target=List.copyOf(target);}
        List<QuerySplit> ordered(){return java.util.stream.Stream.concat(base.stream(),target.stream()).toList();}
    }

    static Admitted plan(Observation original,ActiveGeneration active,SourceCatalogDeclaration catalog,
            MaterializationIntervalClient client,Map<String,String> properties,SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access,IcebergMembershipArchiveReader archive,
            Instant deadline,Runnable requireOwner,List<String> groupingColumns) throws IOException {
        requireQualifiedMode(original.request().mode(),groupingColumns);
        Runnable current=()->{
            requireOwner.run();
            var observed=client.read(original.request(),deadline,access.workflow());
            original.requireSame(observed);
            access.workflow().limit(observed.expiresAt());
            access.requireLive();
        };
        current.run();
        var before=endpoint(original.role(2),properties,secrets,access,archive,current);
        var target=endpoint(original.role(1),properties,secrets,access,archive,current);
        // BASE_PHYSICAL is independently held too. Verify its full original
        // archive and original immutable metadata now, without scanning any
        // base rows before their dedicated Worker authority exists.
        var base=endpoint(original.role(3),properties,secrets,access,archive,current);
        var source=original.request().source().name();
        // Keyed/CDC membership is the connector's proof over exactly these two
        // original endpoint archives. It is derived before any file delta, so an
        // unsupported grouped owner fails closed without an append-shaped result.
        var grouped=grouped(MetaIcebergOriginals.decoder(),original,before,target,groupingColumns,current);
        requireInstallableRoles(original.request().mode());
        var result=MetaIcebergOriginals.decoder().planMaterializationInterval(
                original.request().source().tableUuid(),original.role(1).root(),
                new SourceRef("iceberg",source.catalog(),source.schema(),source.table()),
                before,target,original.request().mode());
        current.run();
        if(result.mode()!=original.request().mode()||result.before()!=original.request().beforeSnapshot()
                ||result.target()!=original.request().targetSnapshot())throw denied();
        return new Admitted(original,active,result,before,target,base,catalog,current,grouped);
    }

    private static org.pangrova.protocol.catalog.MaterializationGroupedMembership grouped(ManagedIcebergDeclaration decoder,
            Observation original,ManagedIcebergDeclaration.IntervalEndpoint before,ManagedIcebergDeclaration.IntervalEndpoint target,
            List<String> groupingColumns,Runnable current)throws IOException{
        var request=original.request();
        if(request.mode()!=ChangeSetMode.AFFECTED_KEY&&request.mode()!=ChangeSetMode.CDC)return null;
        var source=request.source().name();
        org.pangrova.connector.api.materialization.AffectedKeyMembership proven;
        try{
            proven=decoder.planMaterializationGroupedMembership(request.source().tableUuid(),original.role(1).root(),
                    new SourceRef("iceberg",source.catalog(),source.schema(),source.table()),before,target,
                    request.mode(),groupingColumns);
        }catch(UnsupportedOperationException unsupported){
            throw new PangrovaException(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                    "Grouped "+request.mode()+" interval refresh requires the connector's exact endpoint membership");
        }
        current.run();
        if(proven==null||proven.fields().isEmpty())throw denied();
        var names=proven.fields().stream().map(org.pangrova.connector.api.materialization.AffectedKeyMembership.Field::name).toList();
        if(!new java.util.HashSet<>(names).equals(new java.util.HashSet<>(groupingColumns)))throw denied();
        var value=org.pangrova.protocol.catalog.MaterializationGroupedMembership.create(request.mode(),request.baseGeneration(),
                request.beforeSnapshot(),request.targetSnapshot(),request.scope().tenant(),source.catalog(),source.schema(),
                source.table(),request.source().tableUuid(),proven);
        current.run();
        return value;
    }

    private static ManagedIcebergDeclaration.IntervalEndpoint endpoint(Endpoint endpoint,Map<String,String> properties,
            SecretResolver secrets,CoordinatorMetaCatalogAuthority.Access access,IcebergMembershipArchiveReader archive,
            Runnable current)throws IOException {
        current.run();
        var reference=new MetadataReceipt(endpoint.metadataUri(),endpoint.metadata().revision(),endpoint.metadata().contentSha256());
        var objects=MetaIcebergOriginals.open(properties,secrets,access,endpoint.root(),reference);
        String scheme=reference.revision().provider().name().toLowerCase(Locale.ROOT);
        var members=new ManagedIcebergDeclaration.NativeReadMembers(){
            @Override public long memberCount(){return endpoint.membership().originalMemberCount();}
            @Override public MetadataReceipt member(String exactUri)throws IOException {
                var result=archive.find(endpoint.membership(),exactUri,current,access.workflow()).orElseThrow(
                        MetaMaterializationIntervalRead::denied);
                String uri=StorageObjectScope.object(scheme,endpoint.root(),result.uri());
                if(!exactUri.equals(uri)||!result.namespaceId().equals(reference.revision().scopeSha256()))throw denied();
                String key=StorageObjectScope.canonical(scheme,uri).getRawPath().substring(1);
                return new MetadataReceipt(uri,new ExactObjectRevision(reference.revision().provider(),result.namespaceId(),
                        key,result.version(),result.bytes()),result.sha256());
            }
            @Override public MetadataObject metadata(MetadataReceipt receipt,long remaining)throws IOException{
                if(receipt.revision().sizeBytes()>remaining||!member(receipt.uri()).equals(receipt))throw denied();
                current.run();var original=objects.read(List.of(receipt)).get(0);current.run();return original;
            }
            @Override public byte[] data(MetadataReceipt receipt,long maxBytes)throws IOException{
                if(receipt==null||receipt.revision().sizeBytes()>maxBytes||!member(receipt.uri()).equals(receipt))throw denied();
                current.run();var original=objects.data(receipt,maxBytes);current.run();return original.bytes();
            }
        };
        // This checks the exact full archive before returning any provider-read
        // primary. No path-only access or latest HEAD can replace the receipt.
        if(!members.member(reference.uri()).equals(reference))throw denied();
        var primary=members.metadata(reference,org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES);
        current.run();
        return new ManagedIcebergDeclaration.IntervalEndpoint(endpoint.snapshot(),primary,members);
    }

    private static SecurityException denied(){return new SecurityException("Original retained materialization endpoint changed");}
}
