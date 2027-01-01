package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMemberKind;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.io.IOException;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.ManualSelection;

/** Rechecks one exact signed snapshot and admits only a single complete, unfiltered file. */
record MetaIcebergStageSplits(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets) {
    record Prepared(IcebergInputReader.Target target, Input input, QuerySplit split,
                    Optional<MetaQualityRead> quality, Optional<MetaScalarSelection> index) {}

    Prepared prepare(SplitSourceDescriptor source, QuerySession session, Optional<ManualSelection> manual) {
        return prepare(source, session, manual,Optional.empty());
    }

    Prepared prepare(SplitSourceDescriptor source,QuerySession session,Optional<ManualSelection> manual,
            Optional<org.pangrova.connector.api.index.predicate.EqualTo> predicate) {
        var selected = source.relationAuthority().selected().orElseThrow();
        var binding = source.readBinding().orElseThrow();
        if (source.stableRowId() || source.constraint() == Constraint.NONE
                || (!source.constraint().getDomains().isEmpty() && (predicate.isEmpty()
                        || source.constraint().getDomains().keySet().stream().anyMatch(c->!c.columnName().equals(predicate.orElseThrow().column()))))
                || (manual.isPresent() && predicate.isPresent())
                || binding.snapshotId().orElseThrow() != selected.snapshot()
                || !selected.identity().equals(binding.schemaIdentity().orElseThrow().tableIdentity())
                || !source.tableColumns().equals(binding.declaration().requireExactDeclaration().columns())) {
            throw denied();
        }
        var access = catalogs.read(session.tenantId(), session.userIdentity().principal());
        var quality = manual.map(plan -> MetaQualityRead.select(plan, selected, access));
        var checked = MetaTableReadAuthorization.load(selected, access, quality.map(MetaQualityRead::child));
        var input = checked.input();
        var members = requireRoster(input);
        var descriptor = projection.getCatalogDescriptor(selected.name().catalog()).filter(checked.catalog()::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow(MetaIcebergStageSplits::denied);
        var originals = MetaIcebergOriginals.open(descriptor.properties(), secrets, access, input);
        var data = members.get(ReadMemberKind.DATA);
        MetaIcebergOriginals.requireReceipt(originals.directory(), originals.route(), data);
        var closure = originals.read(List.of(selected.metadata(), members.get(ReadMemberKind.MANIFEST_LIST),
                members.get(ReadMemberKind.MANIFEST)));
        try {
            var split = MetaIcebergOriginals.decoder().planSingleFile(descriptor.sourceDeclaration(), selected,
                    closure.get(0), closure.get(1), closure.get(2), data);
            var wire = CanonicalConnectorSplit.from(split);
            if (!data.revision().equals(ExactSourceReadContract.require(wire)) || wire.getStartOffset() != 0
                    || wire.getLength() != data.revision().sizeBytes()) throw denied();
            access.requireLive();
            var index=predicate.flatMap(eq->MetaScalarSelection.select(access,checked.target(),input,source,eq,wire,split.estimatedScanRows()));
            if (predicate.isPresent() && index.isEmpty()) throw denied();
            var physical=index.map(MetaScalarSelection::split).orElse(wire);
            return new Prepared(checked.target(), input, QuerySplit.fromScanMetadata(physical, List.of(data.uri()),
                    split.estimatedScanBytes(), split.estimatedScanRows()), quality, index);
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot verify the selected Iceberg manifest closure", failure);
        }
    }

    /** The original private refresh selects one complete real SDK source, either
     * its current signed legacy roster or the actual Native membership authority. */
    record MaterializationPrepared(IcebergInputReader.Target target,Input input,List<QuerySplit> splits) {
        MaterializationPrepared { splits=List.copyOf(splits); if(splits.isEmpty())throw denied(); }
    }

    MaterializationPrepared prepareMaterialization(SplitSourceDescriptor source,QuerySession session,
            Optional<MetaIcebergNativeMembership> archive) {
        return prepareOriginalSdk(source,session,archive,false);
    }

    MaterializationPrepared prepareExchange(SplitSourceDescriptor source, QuerySession session,
            Optional<MetaIcebergNativeMembership> archive) {
        if (source.relationAuthority().selected().orElseThrow().queryPin().isPresent()
                || session.internalMaterializationExecution() || !source.constraint().getDomains().isEmpty()) throw denied();
        return prepareOriginalSdk(source, session, archive, false);
    }

    MaterializationPrepared prepareDataset(SplitSourceDescriptor source, QuerySession session,
            Optional<MetaIcebergNativeMembership> archive) {
        return prepareOriginalSdk(source,session,archive,true);
    }

    private MaterializationPrepared prepareOriginalSdk(SplitSourceDescriptor source, QuerySession session,
            Optional<MetaIcebergNativeMembership> archive, boolean dataset) {
        var selected=source.relationAuthority().selected().orElseThrow();
        if (dataset != (selected.queryPin().orElse(null) instanceof MetaOrdinaryDatasetSnapshots.Pin)
                || dataset && (!source.constraint().getDomains().isEmpty() || session.snapshotReadFence().isEmpty())) throw denied();
        var binding=source.readBinding().orElseThrow();
        if(source.stableRowId()||source.constraint()==Constraint.NONE
                ||binding.snapshotId().orElseThrow()!=selected.snapshot()
                ||!selected.identity().equals(binding.schemaIdentity().orElseThrow().tableIdentity())
                ||!source.tableColumns().equals(binding.declaration().requireExactDeclaration().columns()))throw denied();
        var access=catalogs.read(session.tenantId(),session.userIdentity().principal());
        var checked=MetaTableReadAuthorization.load(selected,access);
        var input=checked.input();
        if(input.nativeEvidence().isEmpty()){
            if(dataset || !source.constraint().getDomains().isEmpty())throw denied();
            var original=prepare(source,session,Optional.empty(),Optional.empty());
            return new MaterializationPrepared(original.target(),original.input(),List.of(original.split()));
        }
        if(input.rowFilter().isPresent() || input.columns().stream().anyMatch(c->!c.readable()||c.requiresMask()))throw denied();
        var proof=archive.orElseThrow(()->new SecurityException("Missing dedicated Native proof archive role"));
        var descriptor=projection.getCatalogDescriptor(selected.name().catalog()).filter(checked.catalog()::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow(MetaIcebergStageSplits::denied);
        var originals=MetaIcebergOriginals.open(descriptor.properties(),secrets,access,input);
        var primary=originals.primary();
        var root=input.table().location();
        String scheme=input.metadata().provider().name().toLowerCase(java.util.Locale.ROOT);
        java.util.function.Supplier<Input> reselect=()->MetaTableReadAuthorization.load(selected,access).input();
        var members=new org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.NativeReadMembers(){
            @Override public long memberCount(){return input.nativeEvidence().orElseThrow().originalMemberCount();}
            @Override public MetadataReceipt member(String uri)throws IOException{
                var leaf=proof.find(input,uri,reselect,access.workflow()).orElseThrow(MetaIcebergStageSplits::denied);
                String actual=StorageObjectScope.object(scheme,root,leaf.uri());
                if(!actual.equals(uri)||!leaf.namespaceId().equals(input.metadata().scopeSha256()))throw denied();
                String objectKey=StorageObjectScope.canonical(scheme,actual).getRawPath().substring(1);
                return new MetadataReceipt(actual,new org.pangrova.common.file.ExactObjectRevision(input.metadata().provider(),
                        leaf.namespaceId(),objectKey,leaf.version(),leaf.bytes()),leaf.sha256());
            }
            @Override public org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject metadata(
                    MetadataReceipt receipt,long budget)throws IOException{
                if(receipt.revision().sizeBytes()>budget)throw denied();
                reselect.get();
                return originals.read(List.of(receipt)).get(0);
            }
        };
        try {
            var roster=MetaIcebergOriginals.decoder().planNativeMaterializationSnapshotFiles(descriptor.sourceDeclaration(),
                    selected,primary,members);
            var prepared=new java.util.ArrayList<QuerySplit>();
            for(var split:roster){
                var wire=CanonicalConnectorSplit.from(split);
                var receipt=members.member(wire.getOpaqueLocation());
                if(!receipt.revision().equals(ExactSourceReadContract.require(wire))||wire.getStartOffset()!=0
                        ||wire.getLength()!=receipt.revision().sizeBytes())throw denied();
                prepared.add(QuerySplit.fromScanMetadata(wire,List.of(receipt.uri()),split.estimatedScanBytes(),split.estimatedScanRows()));
            }
            reselect.get();access.requireLive();
            return new MaterializationPrepared(checked.target(),input,prepared);
        }catch(IOException failure){throw new CatalogBackendException("Cannot verify original native materialization source",failure);}
    }

    static Map<ReadMemberKind, MetadataReceipt> requireRoster(Input input) {
        if (input.membershipSha256().isPresent() || input.signedRosterSha256().isEmpty() || input.members().size() != 3
                || input.rowFilter().isPresent() || input.columns().stream().anyMatch(c -> c.requiresMask())) {
            throw denied();
        }
        var root = input.table().location();
        var provider = StorageObjectScope.requireRemoteProvider(root);
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        String bucket = StorageObjectScope.canonical(scheme, root).getRawAuthority();
        if (input.metadata().provider() != provider) throw denied();
        var members = new EnumMap<ReadMemberKind, MetadataReceipt>(ReadMemberKind.class);
        for (var member : input.members()) {
            var revision = member.object().revision();
            if (member.kind() == ReadMemberKind.DELETE || revision.provider() != provider
                    || !revision.scopeSha256().equals(input.metadata().scopeSha256())) throw denied();
            String uri = StorageObjectScope.object(scheme, root, scheme + "://" + bucket + "/" + revision.objectKey());
            var receipt = new MetadataReceipt(uri, revision, member.object().contentSha256());
            if (members.put(member.kind(), receipt) != null) throw denied();
        }
        return Map.copyOf(members);
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("The authorized snapshot does not cover this single-file scan");
    }
}
