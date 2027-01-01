package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.MaterializationAuthorityClient;
import org.pangrova.metastore.client.MaterializationAuthorityClient.ActiveGeneration;
import org.pangrova.metastore.client.RetainedIcebergOriginalRead;
import org.pangrova.protocol.catalog.MaterializationGroupedMembership;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.metastore.client.MaterializationIntervalClient;
import org.pangrova.metastore.client.MaterializationIntervalClient.Endpoint;
import org.pangrova.metastore.client.MaterializationIntervalClient.Observation;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.bootstrap.IcebergMembershipArchiveReader;

import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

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
            var name=parts.get(parts.size()-1);
            if(names.contains(name))return List.of();
            names.add(name);
        }
        return List.copyOf(names);
    }

    record Admitted(Observation original,ActiveGeneration active,ManagedIcebergDeclaration.MaterializationInterval plan,
            ManagedIcebergDeclaration.IntervalEndpoint before,ManagedIcebergDeclaration.IntervalEndpoint target,
            ManagedIcebergDeclaration.IntervalEndpoint base,SourceCatalogDeclaration catalog,Runnable requireCurrent,
            MaterializationGroupedMembership grouped) {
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

        /** Bind the immutable physical base from the third role, never from the current logical head. */
        ConnectorReadSelection baseSelection() {
            requireCurrent.run();
            var endpoint = original.role(3);
            var decoder = MetaIcebergOriginals.decoder();
            var fields = decoder.exactSnapshotFields(endpoint.tableUuid(), endpoint.root(), endpoint.snapshot(),
                    base.primary());
            return decoder.bind(new SchemaTableName(endpoint.table().schema(), endpoint.table().table()),
                    endpoint.tableUuid(), endpoint.root(), endpoint.snapshot(), fields, base.primary());
        }

        /** Whole immutable base plus only the actual SDK-selected target files. The
         * base predicate is independently proved for replacement intervals. */
        RoleSplits roles(SelectedTableRead selectedBase,SelectedTableRead selectedTarget)throws IOException{
            requireCurrent.run();
            if(plan.mode()==ChangeSetMode.AFFECTED_KEY||plan.mode()==ChangeSetMode.CDC){
                if(grouped==null||!grouped.equals(original.request().grouped()))throw denied();
                var baseFiles=splits(selectedBase,base,original.role(3));
                var targetFiles=splits(selectedTarget,target,original.role(1));
                if(baseFiles.isEmpty()||targetFiles.isEmpty())throw denied();
                requireCurrent.run();
                return new RoleSplits(baseFiles.stream().map(RoleMember::split).toList(),
                        targetFiles.stream().map(RoleMember::split).toList());
            }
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
        var decoder=MetaIcebergOriginals.decoder();
        MaterializationGroupedMembership grouped = null;
        ManagedIcebergDeclaration.MaterializationInterval result;
        var request = original.request();
        if (MaterializationGroupedMembership.grouped(request.mode())) {
            grouped = proveGrouped(decoder, request.mode(), request.baseGeneration(), request.scope().tenant(),
                    source, request.source().tableUuid(), original.role(1).root(), before, target,
                    groupingColumns, current);
            result=keyedInterval(original,grouped);
        }else{
            result=decoder.planMaterializationInterval(
                    original.request().source().tableUuid(),original.role(1).root(),
                    new SourceRef("iceberg",source.catalog(),source.schema(),source.table()),
                    before,target,original.request().mode());
        }
        current.run();
        if(result.mode()!=original.request().mode()||result.before()!=original.request().beforeSnapshot()
                ||result.target()!=original.request().targetSnapshot())throw denied();
        return new Admitted(original,active,result,before,target,base,catalog,current,grouped);
    }

    private static String hex(com.google.protobuf.ByteString value){
        return java.util.HexFormat.of().formatHex(value.toByteArray());
    }

    /** Exact grouped interval commitment from the original held endpoints. */
    static ManagedIcebergDeclaration.MaterializationInterval keyedInterval(Observation original,
            MaterializationGroupedMembership grouped){
        var request=original.request();
        if((request.mode()!=ChangeSetMode.AFFECTED_KEY&&request.mode()!=ChangeSetMode.CDC)
                ||grouped==null||!grouped.equals(request.grouped()))throw denied();
        var target=original.role(1).wire();var before=original.role(2).wire();
        if(before.getRole()!=2||target.getRole()!=1||before.getSnapshotId()!=request.beforeSnapshot()
                ||target.getSnapshotId()!=request.targetSnapshot()
                ||!uuid(before.getTableUuid()).equals(request.source().tableUuid())
                ||!uuid(target.getTableUuid()).equals(request.source().tableUuid())
                ||!before.getRoot().equals(target.getRoot())||before.getRoot().isBlank())throw denied();
        var fingerprint=org.pangrova.protocol.catalog.MaterializationIntervalFingerprint.keyed(request.mode(),
                request.source().tableUuid(),target.getRoot(),request.beforeSnapshot(),request.targetSnapshot(),
                hex(before.getNativeHeadSha256()),hex(before.getNativeMembershipSha256()),
                hex(target.getNativeHeadSha256()),hex(target.getNativeMembershipSha256()),grouped.sha256Hex());
        return new ManagedIcebergDeclaration.MaterializationInterval(request.mode(),request.beforeSnapshot(),
                request.targetSnapshot(),List.of(),List.of(),List.of(),List.of(),List.of(),List.of(),fingerprint);
    }

    /** The unsigned observations and the acquired roles must yield the same canonical membership. */
    private static MaterializationGroupedMembership proveGrouped(ManagedIcebergDeclaration decoder,
            ChangeSetMode mode, UUID baseGeneration, String tenant, MaterializationAuthorityClient.Name source,
            UUID tableUuid, String root, ManagedIcebergDeclaration.IntervalEndpoint before,
            ManagedIcebergDeclaration.IntervalEndpoint target, List<String> groupingColumns, Runnable current)
            throws IOException {
        AffectedKeyMembership proven;
        try {
            proven = decoder.planMaterializationGroupedMembership(tableUuid, root,
                    new SourceRef("iceberg", source.catalog(), source.schema(), source.table()),
                    before, target, mode, groupingColumns);
        } catch (UnsupportedOperationException unsupported) {
            throw unavailableGrouped(mode);
        }
        current.run();
        if (proven == null || proven.fields().size() != groupingColumns.size()
                || !proven.fields().stream().map(AffectedKeyMembership.Field::name)
                        .collect(java.util.stream.Collectors.toSet()).equals(java.util.Set.copyOf(groupingColumns))) {
            throw denied();
        }
        // A proven zero-tuple membership still binds the two distinct original
        // snapshots and the full grouping layout. Absent evidence failed above.
        return MaterializationGroupedMembership.create(mode, baseGeneration, before.snapshot(), target.snapshot(),
                tenant, source.catalog(), source.schema(), source.table(), tableUuid, proven);
    }

    private static ManagedIcebergDeclaration.IntervalEndpoint endpoint(Endpoint endpoint,Map<String,String> properties,
            SecretResolver secrets,CoordinatorMetaCatalogAuthority.Access access,IcebergMembershipArchiveReader archive,
            Runnable current)throws IOException {
        current.run();
        var reference=new MetadataReceipt(endpoint.metadataUri(),endpoint.metadata().revision(),endpoint.metadata().contentSha256());
        return intervalEndpoint(reference,endpoint.root(),endpoint.membership(),endpoint.snapshot(),
                properties,secrets,access,archive,current);
    }

    static void requireFirstSnapshot(IcebergInputReader.Input target, ChangeSetMode mode, List<String> grouping,
            Map<String,String> properties, SecretResolver secrets, CoordinatorMetaCatalogAuthority.Access access,
            IcebergMembershipArchiveReader archive, Runnable current) throws IOException {
        current.run();
        var reference = new MetadataReceipt(target.table().metadataLocation(), target.metadata(), target.metadataSha256());
        var root = target.table().location();
        var endpoint = intervalEndpoint(reference, root, target.nativeEvidence().orElseThrow(
                MetaMaterializationIntervalRead::denied), target.snapshot().snapshotId(),
                properties, secrets, access, archive, current);
        MetaIcebergOriginals.decoder().requireFirstSnapshot(target.uuid(), root, endpoint, mode, grouping);
        current.run();
    }

    private static ManagedIcebergDeclaration.IntervalEndpoint intervalEndpoint(MetadataReceipt reference,String root,
            org.pangrova.metastore.client.IcebergNativeMembershipEvidence membership,long snapshot,
            Map<String,String> properties,SecretResolver secrets,CoordinatorMetaCatalogAuthority.Access access,
            IcebergMembershipArchiveReader archive,Runnable current)throws IOException {
        var objects=MetaIcebergOriginals.open(properties,secrets,access,root,reference);
        String scheme=reference.revision().provider().name().toLowerCase(Locale.ROOT);
        var members=new ManagedIcebergDeclaration.NativeReadMembers(){
            @Override public long memberCount(){return membership.originalMemberCount();}
            @Override public MetadataReceipt member(String exactUri)throws IOException {
                var result=archive.find(membership,exactUri,current,access.workflow()).orElseThrow(
                        MetaMaterializationIntervalRead::denied);
                String uri=StorageObjectScope.object(scheme,root,result.uri());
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
        return new ManagedIcebergDeclaration.IntervalEndpoint(snapshot,primary,members);
    }

    /** Exact before/target membership owned before the interval request is signed.
     * Existing Meta retained-original proofs supply both original native archives;
     * the connector proves the grouping tuples over those same two archives. */
    static MaterializationGroupedMembership prepareGrouped(
            ChangeSetMode mode,UUID baseGeneration,MaterializationAuthorityClient.Scope scope,
            String catalogIncarnation,long catalogRevision,MaterializationAuthorityClient.Name sourceName,
            UUID tableUuid,MaterializationAuthorityClient.RetainedSource before,long beforeSnapshot,
            IcebergInputReader.Input targetInput,long targetSnapshot,long targetHeadRevision,List<String> groupingColumns,
            Map<String,String> properties,SecretResolver secrets,CoordinatorMetaCatalogAuthority.Access access,
            IcebergMembershipArchiveReader archive,Instant deadline,Runnable current)throws IOException {
        if(mode!=ChangeSetMode.AFFECTED_KEY&&mode!=ChangeSetMode.CDC)throw denied();
        if(groupingColumns==null||groupingColumns.isEmpty()||before.snapshot().isEmpty()
                ||before.snapshot().orElseThrow()!=beforeSnapshot||targetSnapshot<=0||targetHeadRevision<=0
                ||!before.source().equals(sourceName))throw denied();
        // Proving a changed identifier compares entire rows, including fields outside the SELECT list.
        if (targetInput.rowFilter().isPresent() || targetInput.columns().isEmpty()
                || targetInput.columns().stream().anyMatch(column -> !column.readable() || column.requiresMask())) {
            throw denied();
        }
        var client=access.runtime().managedIcebergCatalogAuthority();
        var previous=retained(client,scope,catalogIncarnation,catalogRevision,sourceName,tableUuid,
                before.headRevision(),beforeSnapshot,deadline,access.workflow(),mode);
        if(!before.tableUuid().equals(tableUuid)||!before.root().equals(previous.tableRoot())
                ||!before.metadataUri().equals(previous.metadataUri())
                ||!before.metadata().revision().equals(previous.metadata())
                ||!before.metadata().contentSha256().equals(previous.metadataSha256())
                ||previous.snapshot()!=beforeSnapshot
                ||previous.projection().getRetained().getHeadRevision()!=before.headRevision()
                ||!uuid(previous.projection().getRetained().getTableUuid()).equals(tableUuid)
                ||previous.nativeEvidence().isEmpty()||!previous.projection().hasMembershipSha256()
                ||!HexFormat.of().formatHex(previous.projection().getMembershipSha256().toByteArray())
                        .equals(HexFormat.of().formatHex(before.proofSha256().toByteArray()))){
            throw unavailableGrouped(mode);
        }
        var targetRetained=retained(client,scope,catalogIncarnation,catalogRevision,sourceName,tableUuid,
                targetHeadRevision,targetSnapshot,deadline,access.workflow(),mode);
        if (!previous.sourcePolicySha256().equals(targetRetained.sourcePolicySha256())
                || !previous.tableRoot().equals(targetRetained.tableRoot())) throw denied();
        if(!targetInput.uuid().equals(tableUuid)||targetInput.snapshot().snapshotId()!=targetSnapshot
                ||targetInput.snapshot().headRevision()!=targetHeadRevision
                ||!targetInput.table().location().equals(targetRetained.tableRoot())
                ||!targetInput.table().metadataLocation().equals(targetRetained.metadataUri())
                ||!targetInput.metadata().equals(targetRetained.metadata())
                ||!targetInput.metadataSha256().equals(targetRetained.metadataSha256())
                ||targetRetained.snapshot()!=targetSnapshot
                ||targetRetained.projection().getRetained().getHeadRevision()!=targetHeadRevision
                ||!uuid(targetRetained.projection().getRetained().getTableUuid()).equals(tableUuid)
                ||targetRetained.nativeEvidence().isEmpty()
                ||targetInput.membershipSha256().isPresent()&&(!targetRetained.projection().hasMembershipSha256()
                        ||!targetInput.membershipSha256().orElseThrow().equals(HexFormat.of()
                                .formatHex(targetRetained.projection().getMembershipSha256().toByteArray())))){
            throw unavailableGrouped(mode);
        }
        var beforeEndpoint=intervalEndpoint(new MetadataReceipt(previous.metadataUri(),previous.metadata(),
                        previous.metadataSha256()),previous.tableRoot(),previous.nativeEvidence().orElseThrow(),
                beforeSnapshot,properties,secrets,access,archive,current);
        var targetEndpoint=intervalEndpoint(new MetadataReceipt(targetRetained.metadataUri(),targetRetained.metadata(),
                        targetRetained.metadataSha256()),targetRetained.tableRoot(),targetRetained.nativeEvidence().orElseThrow(),
                targetSnapshot,properties,secrets,access,archive,current);
        return proveGrouped(MetaIcebergOriginals.decoder(), mode, baseGeneration, scope.tenant(), sourceName,
                tableUuid, targetRetained.tableRoot(), beforeEndpoint, targetEndpoint, groupingColumns, current);
    }

    private static RetainedIcebergOriginalRead retained(
            org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient client,
            MaterializationAuthorityClient.Scope scope,String catalogIncarnation,long catalogRevision,
            MaterializationAuthorityClient.Name sourceName,UUID tableUuid,long headRevision,long snapshot,
            Instant deadline,org.pangrova.metastore.client.MetaCallDeadline workflow,ChangeSetMode mode){
        try{
            return client.retainedOriginal(scope.tenant(),scope.principal(),sourceName.catalog(),catalogIncarnation,
                    catalogRevision,sourceName.schema(),sourceName.table(),tableUuid,headRevision,snapshot,
                    scope.authorizationRevision(),deadline,workflow);
        }catch(StatusRuntimeException unavailable){throw unavailableGrouped(mode);}
    }

    private static UUID uuid(com.google.protobuf.ByteString value){
        if(value==null||value.size()!=16)throw denied();
        var buffer=value.asReadOnlyByteBuffer();
        return new UUID(buffer.getLong(),buffer.getLong());
    }

    private static PangrovaException unavailableGrouped(ChangeSetMode mode){
        return new PangrovaException(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                "Grouped "+mode+" interval refresh requires retained original endpoint membership");
    }

    private static SecurityException denied(){return new SecurityException("Original retained materialization endpoint changed");}
}
