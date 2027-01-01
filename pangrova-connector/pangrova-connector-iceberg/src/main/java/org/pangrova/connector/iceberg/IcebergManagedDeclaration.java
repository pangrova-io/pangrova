package org.pangrova.connector.iceberg;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.UUID;

/** The official SDK decodes one bounded primary object. This path owns no FileIO or catalog. */
public final class IcebergManagedDeclaration implements ManagedIcebergDeclaration, org.pangrova.connector.api.metadata.ManagedIndexSnapshotRefs,
        org.pangrova.connector.api.metadata.ManagedScalarInput, org.pangrova.connector.api.index.LocalScalarOutput {
    private static final int MAX_FIELDS = 1024;
    @Override public org.pangrova.connector.api.clustering.ClusteringMaintenance.Status clusteringStatus(UUID uuid,
            String root,long snapshot,MetadataObject original,NativeReadMembers members)throws IOException {
        var metadata=IcebergOriginalMetadata.read(uuid,root,original);
        if(snapshot<=0||metadata.currentSnapshot()==null||metadata.currentSnapshot().snapshotId()!=snapshot) {
            throw new IllegalArgumentException("Changed original clustering status snapshot");
        }
        var declaration=IcebergClusteringDefinition.read(metadata.schema(),metadata.properties(),metadata.sortOrder());
        var mode=declaration.map(IcebergClusteringDefinition.Declaration::mode).orElse(null);
        var sequences=new java.util.HashSet<Long>();
        if(mode==org.pangrova.connector.api.enums.ClusteringMode.INTERLEAVE) {
            var generation=declaration.orElseThrow().generation();
            for(var version=metadata.currentSnapshot();version!=null;){
                if(generation.equals(version.summary().get(IcebergClusteringDefinition.RECLUSTER_GENERATION)))sequences.add(version.sequenceNumber());
                var parent=version.parentId();version=parent==null?null:metadata.snapshot(parent);
            }
        }
        var counts=new int[2];
        try(var io=new IcebergArchiveClosureFileIO(root,original,members)) {
            var selected=new IcebergRetainedSnapshotClosure.Selection(metadata.uuid(),root,original.receipt().uri(),
                    snapshot,metadata.currentSnapshot().sequenceNumber());
            var proof=IcebergRetainedSnapshotClosure.verify(selected,io,required->{
                if(io.selected(required.uri()).revision().sizeBytes()!=required.expectedBytes())throw new IllegalArgumentException("Clustering member size changed");
            },ignored->{},file->{
                if(file instanceof org.apache.iceberg.DataFile data){
                    counts[0]=Math.addExact(counts[0],1);
                    if(mode==org.pangrova.connector.api.enums.ClusteringMode.LINEAR
                            && java.util.Objects.equals(data.sortOrderId(),metadata.sortOrder().orderId())
                            || mode==org.pangrova.connector.api.enums.ClusteringMode.INTERLEAVE
                            && data.fileSequenceNumber()!=null&&sequences.contains(data.fileSequenceNumber())) {
                        counts[1]=Math.addExact(counts[1],1);
                    }
                }
            });
            io.requireComplete();
            if(proof.deleteFiles()!=0 || proof.dataFiles()!=counts[0])throw new IllegalArgumentException("Unqualified clustering metadata closure");
        }catch(java.io.UncheckedIOException failure){throw failure.getCause();}
        return new org.pangrova.connector.api.clustering.ClusteringMaintenance.Status(declaration.map(d->d.fields().stream()
                .map(org.apache.iceberg.types.Types.NestedField::name).toList()).orElse(List.of()),mode,counts[0],counts[1]);
    }

    @Override public ClusteringOrderDraft prepareClusteringOrder(UUID tableUuid,String root,MetadataObject original,
            List<String> columns,org.pangrova.connector.api.enums.ClusteringMode mode,UUID operation) {
        return IcebergNativeClusteringOrder.prepare(tableUuid,root,original,columns,mode,operation);
    }

    @Override public void verifyClusteringOrder(UUID tableUuid,String root,MetadataObject original,MetadataObject candidate,
            List<String> columns,org.pangrova.connector.api.enums.ClusteringMode mode,UUID operation) {
        IcebergNativeClusteringOrder.verify(tableUuid,root,original,candidate,columns,mode,operation);
    }

    @Override public Optional<Candidate> prepareIndexRef(Owner owner,MetadataObject previous,boolean attach,UUID operation){
        return IcebergIndexSnapshotRefs.prepare(owner,previous,attach,operation);
    }
    @Override public boolean hasIndexRef(Owner owner,MetadataObject committed){
        return IcebergIndexSnapshotRefs.present(owner,original(owner.tableUuid(),owner.root(),committed));
    }
    @Override public boolean hasExactlyIndexRefs(List<Owner> expected,MetadataObject committed){
        return IcebergIndexSnapshotRefs.exact(expected,committed);
    }
    @Override public void verifyIndexRef(Owner owner,MetadataObject previous,MetadataObject next,boolean attach){
        IcebergIndexSnapshotRefs.verify(owner,previous,next,attach);
    }


    /** The host explicitly configures a separate absolute local index root. Never reuse this writer for table data. */
    @Override
    public Optional<org.pangrova.connector.api.index.FileSystemAccessor> createOnlyLocal(String configuredRoot) {
        var conf = new org.apache.hadoop.conf.Configuration(false);
        conf.set("fs.defaultFS", "file:///");
        conf.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        return new org.pangrova.connector.iceberg.fs.IcebergFileSystemAccessor(
                new org.apache.iceberg.hadoop.HadoopFileIO(conf)).createOnlyLocal(configuredRoot);
    }

    @Override
    public Map<Integer, String> exactSnapshotFields(UUID tableUuid, String tableRoot, long snapshotId,
            MetadataObject object) {
        var metadata = original(tableUuid, tableRoot, object);
        var snapshot = metadata.currentSnapshot();
        if (snapshotId <= 0 || snapshot == null || snapshot.snapshotId() != snapshotId
                || snapshot.schemaId() == null || snapshot.schemaId() != metadata.currentSchemaId()
                || metadata.schema().columns().isEmpty()) {
            throw new IllegalArgumentException("No exact current Iceberg snapshot schema");
        }
        var fields = new java.util.TreeMap<Integer, String>();
        var names = new java.util.HashSet<String>();
        for (var field : metadata.schema().columns()) {
            if (field.fieldId() <= 0 || field.name().isBlank() || !names.add(field.name())
                    || fields.putIfAbsent(field.fieldId(), field.name()) != null) {
                throw new IllegalArgumentException("Incomplete native Iceberg field identity");
            }
        }
        return Map.copyOf(fields);
    }

    @Override
    public RefreshDraft prepareRefresh(ConnectorReadSelection source, MetadataObject metadata,
            List<String> projection, String targetRoot) {
        if (!(source.handle() instanceof Declaration bound) || !bound.receipt().equals(metadata.receipt())
                || projection.isEmpty() || projection.size() > MAX_FIELDS) {
            throw new IllegalArgumentException("Missing exact refresh source or projection");
        }
        StorageObjectScope.canonical("s3", targetRoot);
        var root = bound.identity().location();
        if (targetRoot.endsWith("/") || root.equals(targetRoot) || root.startsWith(targetRoot + "/")
                || targetRoot.startsWith(root + "/")) {
            throw new IllegalArgumentException("A refresh requires a separate private table root");
        }
        var selected = original(UUID.fromString(bound.identity().formatTableUuid()), root, metadata);
        if (source.state() == ReadSnapshotState.EMPTY) {
            IcebergPublicationMetadata.requireInitial(selected);
            if (source.snapshotId().isPresent() || bound.sequence() != 0 || source.statistics().rowCount()!=0
                    || source.statistics().dataSize()!=0 || source.statistics().sourceWorkUnits()!=0) {
                throw new IllegalArgumentException("Changed original empty refresh source");
            }
        } else if (source.state()!=ReadSnapshotState.SNAPSHOT || selected.currentSnapshot() == null
                || selected.currentSnapshot().snapshotId() != source.snapshotId().orElseThrow()) {
            throw new IllegalArgumentException("Changed refresh source snapshot");
        }
        if (!sourceIdentity(selected, bound.receipt()).equals(source.sourceIdentity())) {
            throw new IllegalArgumentException("Changed exact refresh source receipt");
        }
        var fields = selected.schema().columns().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                org.apache.iceberg.types.Types.NestedField::name, java.util.function.Function.identity()));
        var names = List.copyOf(projection);
        if (names.stream().distinct().count() != names.size() || !fields.keySet().containsAll(names)) {
            throw new IllegalArgumentException("Expected a unique top-level projection of the original source");
        }
        // Do not copy source history, partitioning, policies or table properties into a new physical identity.
        var schema = new Schema(names.stream().map(fields::get).toList());
        var empty = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(), SortOrder.unsorted(),
                targetRoot, Map.of("format-version", "2"));
        var draft = IcebergPublicationMetadata.initial(empty);
        return new RefreshDraft(UUID.fromString(empty.uuid()), targetRoot, draft.uri(), draft.bytes());
    }

    @Override
    public RefreshDraft prepareGroupedRefresh(ConnectorReadSelection source, MetadataObject metadata,
            List<OutputColumn> output, String targetRoot) {
        if (!(source.handle() instanceof Declaration bound) || !bound.receipt().equals(metadata.receipt())
                || output == null || output.isEmpty() || output.size() > MAX_FIELDS) {
            throw new IllegalArgumentException("Missing exact grouped refresh source or output");
        }
        StorageObjectScope.canonical("s3", targetRoot);
        var root = bound.identity().location();
        if (targetRoot.endsWith("/") || root.equals(targetRoot) || root.startsWith(targetRoot + "/")
                || targetRoot.startsWith(root + "/")) {
            throw new IllegalArgumentException("A refresh requires a separate private table root");
        }
        var selected = original(UUID.fromString(bound.identity().formatTableUuid()), root, metadata);
        if (source.state() == ReadSnapshotState.EMPTY) {
            IcebergPublicationMetadata.requireInitial(selected);
            if (source.snapshotId().isPresent() || bound.sequence() != 0 || source.statistics().rowCount() != 0
                    || source.statistics().dataSize() != 0 || source.statistics().sourceWorkUnits() != 0) {
                throw new IllegalArgumentException("Changed original empty refresh source");
            }
        } else if (source.state() != ReadSnapshotState.SNAPSHOT || selected.currentSnapshot() == null
                || selected.currentSnapshot().snapshotId() != source.snapshotId().orElseThrow()) {
            throw new IllegalArgumentException("Changed refresh source snapshot");
        }
        if (!sourceIdentity(selected, bound.receipt()).equals(source.sourceIdentity())) {
            throw new IllegalArgumentException("Changed exact refresh source receipt");
        }
        var names = new java.util.HashSet<String>();
        var fields = new java.util.ArrayList<org.apache.iceberg.types.Types.NestedField>();
        for (int index = 0; index < output.size(); index++) {
            var column = output.get(index);
            if (!names.add(column.name())) {
                throw new IllegalArgumentException("Expected unique grouped materialization target fields");
            }
            fields.add(org.apache.iceberg.types.Types.NestedField.optional(index + 1, column.name(),
                    groupedIcebergType(column.type())));
        }
        var schema = new Schema(fields);
        var empty = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(), SortOrder.unsorted(),
                targetRoot, Map.of("format-version", "2"));
        var draft = IcebergPublicationMetadata.initial(empty);
        return new RefreshDraft(UUID.fromString(empty.uuid()), targetRoot, draft.uri(), draft.bytes());
    }

    private static org.apache.iceberg.types.Type groupedIcebergType(
            org.pangrova.types.enums.PangrovaType type) {
        return switch (type) {
            case BOOLEAN -> org.apache.iceberg.types.Types.BooleanType.get();
            case INTEGER -> org.apache.iceberg.types.Types.IntegerType.get();
            case BIGINT -> org.apache.iceberg.types.Types.LongType.get();
            case FLOAT -> org.apache.iceberg.types.Types.FloatType.get();
            case DOUBLE -> org.apache.iceberg.types.Types.DoubleType.get();
            case VARCHAR -> org.apache.iceberg.types.Types.StringType.get();
            case DATE -> org.apache.iceberg.types.Types.DateType.get();
            default -> throw new IllegalArgumentException("Unsupported grouped materialization target type");
        };
    }

    @Override
    public Publication publication(UUID tableUuid, String tableRoot, MetadataObject metadata,
            Optional<MetadataObject> previous) {
        var current = original(tableUuid, tableRoot, metadata);
        var snapshot = current.currentSnapshot();
        if (previous.isEmpty()) {
            IcebergPublicationMetadata.requireInitial(current);
        } else {
            var previousObject = previous.orElseThrow();
            var parent = original(tableUuid, tableRoot, previousObject);
            var base = parent.currentSnapshot();
            if (base == null) IcebergPublicationMetadata.requireInitial(parent);
            requireSameTable(metadata, previousObject, current, parent);
            if (snapshot == null || !org.apache.iceberg.DataOperations.APPEND.equals(snapshot.operation())
                    || !java.util.Objects.equals(snapshot.parentId(), base == null ? null : base.snapshotId())
                    || snapshot.sequenceNumber() != Math.addExact(parent.lastSequenceNumber(), 1)
                    || current.lastSequenceNumber() != snapshot.sequenceNumber()
                    || snapshot.schemaId() == null || snapshot.schemaId() != current.currentSchemaId()) {
                throw new IllegalArgumentException("Expected a direct managed Iceberg append");
            }
        }
        var fields = current.schema().columns().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                org.apache.iceberg.types.Types.NestedField::fieldId, org.apache.iceberg.types.Types.NestedField::name));
        return new Publication(snapshot == null ? OptionalLong.empty() : OptionalLong.of(snapshot.snapshotId()),
                current.lastSequenceNumber(), fields, current.properties());
    }

    private static void requireSameTable(MetadataObject metadata, MetadataObject previousObject,
            TableMetadata current, TableMetadata parent) {
        var history = current.previousFiles();
        if (!metadata.receipt().revision().scopeSha256()
                .equals(previousObject.receipt().revision().scopeSha256())
                || metadata.receipt().uri().equals(previousObject.receipt().uri())
                || history.isEmpty()
                || !history.get(history.size() - 1).file().equals(previousObject.receipt().uri())
                || !current.schema().sameSchema(parent.schema())
                || current.currentSchemaId() != parent.currentSchemaId()
                || !current.properties().equals(parent.properties())
                || current.defaultSpecId() != parent.defaultSpecId()
                || current.defaultSortOrderId() != parent.defaultSortOrderId()) {
            throw new IllegalArgumentException("Expected a direct managed Iceberg append");
        }
    }

    static TableMetadata original(UUID uuid, String root, MetadataObject object) {
        return IcebergOriginalMetadata.read(uuid,root,object);
    }

    @Override
    public ConnectorReadSelection bind(SchemaTableName table, UUID tableUuid, String tableRoot, long snapshotId,
            Map<Integer, String> fields, MetadataObject metadata) {
        if (table.schema().isBlank() || table.table().isBlank() || table.table().contains("$")
                || tableUuid.equals(new UUID(0, 0)) || snapshotId <= 0 || fields.isEmpty()
                || fields.size() > MAX_FIELDS) {
            throw new IllegalArgumentException("Invalid managed Iceberg declaration");
        }
        var roster = Map.copyOf(fields);
        var receipt = metadata.receipt();
        var original = original(tableUuid, tableRoot, metadata);
        requireHead(original, tableUuid, tableRoot, snapshotId, roster);
        var identity = IcebergReadBinder.liveIdentity(original);
        var declaration = IcebergCatalogTables.declaration(table, original.schema(), original.properties(),
                Optional.of(identity));
        var schema = new ConnectorReadSchemaIdentity(identity, "iceberg.table-fields.v1", declaration.typedColumns(),
                FieldIdStability.NON_REUSABLE_NAMESPACE);
        var owner = new PhysicalSourceOwner(IcebergReadBinder.identity(original, null));
        return new ConnectorReadSelection(new Declaration(identity, receipt, original.currentSchemaId(),
                original.currentSnapshot().sequenceNumber(), Optional.of(new GeneratedSnapshot(snapshotId,
                        IcebergReadBinder.identity(original, original.currentSnapshot()), owner, schema))),
                new ConnectorTableReadMetadata(declaration, TableDeclarationEvidence.EXACT),
                IcebergStatisticsCollector.summaryEstimates(original.currentSnapshot()),
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(snapshotId), sourceIdentity(original, receipt),
                Optional.of(schema), Optional.empty(), Optional.of(owner));
    }

    @Override
    public ConnectorReadSelection bindEmptyDeclaration(SchemaTableName table, UUID tableUuid, String tableRoot,
            Map<Integer,String> fields, MetadataObject metadata) {
        if (table.schema().isBlank() || table.table().isBlank() || table.table().contains("$")
                || tableUuid.equals(new UUID(0,0)) || fields.isEmpty() || fields.size()>MAX_FIELDS) {
            throw new IllegalArgumentException("Invalid original empty Iceberg declaration");
        }
        var retained=original(tableUuid,tableRoot,metadata);
        IcebergPublicationMetadata.requireInitial(retained);
        var columns=retained.schema().columns();
        if (columns.size()!=fields.size() || columns.stream().anyMatch(field->field.fieldId()<=0
                || !field.name().equals(fields.get(field.fieldId())))) {
            throw new IllegalArgumentException("Empty Iceberg fields differ from their original SDK declaration");
        }
        var identity=IcebergReadBinder.liveIdentity(retained);
        var declaration=IcebergCatalogTables.declaration(table,retained.schema(),retained.properties(),
                Optional.of(identity));
        var schema=new ConnectorReadSchemaIdentity(identity,"iceberg.table-fields.v1",declaration.typedColumns(),
                FieldIdStability.NON_REUSABLE_NAMESPACE);
        return new ConnectorReadSelection(new Declaration(identity,metadata.receipt(),retained.currentSchemaId(),0,Optional.empty()),
                new ConnectorTableReadMetadata(declaration,TableDeclarationEvidence.EXACT),
                new org.pangrova.connector.api.metadata.table.TableStatistics(0,0,0,Map.of()),
                ReadSnapshotState.EMPTY,OptionalLong.empty(),sourceIdentity(retained,metadata.receipt()),
                Optional.of(schema),Optional.empty(),Optional.empty());
    }

    @Override
    public RetainedWrite retainedWrite(UUID uuid, String root, long snapshot, Map<Integer, String> fields,
            MetadataObject metadata, String tenant, String versionBefore) {
        var table = original(uuid, root, metadata);
        requireHead(table, uuid, root, snapshot, fields);
        var current = table.currentSnapshot();
        var marker = current.summary();
        if (!IcebergReadBinder.currentVersion(table).token().equals(versionBefore)
                || !tenant.equals(marker.get(IcebergDistributedCommitMarker.TENANT_ID))) {
            throw new IllegalArgumentException("Iceberg parent belongs to a different version or tenant");
        }
        long base = Long.parseLong(marker.get(IcebergDistributedCommitMarker.BASE_SNAPSHOT_ID));
        if (base != (current.parentId() == null ? -1L : current.parentId())) {
            throw new IllegalArgumentException("Iceberg parent snapshot differs from the original write");
        }
        return new RetainedWrite(marker.get(IcebergDistributedCommitMarker.EXECUTION_ID),
                marker.get(IcebergDistributedCommitMarker.FINGERPRINT), base, current.sequenceNumber());
    }

    @Override
    public long ancestorSequence(UUID tableUuid, String tableRoot, long headSnapshot, long ancestor,
            MetadataObject object) {
        var metadata = original(tableUuid, tableRoot, object);
        var current = metadata.currentSnapshot();
        if (ancestor <= 0 || current == null || current.snapshotId() != headSnapshot) {
            throw new IllegalArgumentException("Missing selected Iceberg head");
        }
        while (current.parentId() != null) {
            var parent = metadata.snapshot(current.parentId());
            if (parent == null || parent.sequenceNumber() <= 0 || parent.sequenceNumber() >= current.sequenceNumber()) {
                break;
            }
            if (parent.snapshotId() == ancestor) return parent.sequenceNumber();
            current = parent;
        }
        throw new IllegalArgumentException("Iceberg snapshot is not retained in the selected ancestry");
    }

    @Override
    public long snapshotSequence(ConnectorReadSelection selected) {
        if (!(selected.handle() instanceof Declaration declaration)) {
            throw new IllegalArgumentException("Not an original managed Iceberg declaration");
        }
        return declaration.sequence();
    }

    @Override
    public ConnectorSplit planSingleFile(SourceCatalogDeclaration catalog, SelectedTableRead selected,
            MetadataObject metadata, MetadataObject manifestList, MetadataObject manifest,
            MetadataReceipt data) throws IOException {
        return plan(catalog, selected, metadata, manifestList, manifest, data).split();
    }

    @Override
    public List<ConnectorSplit> planNativeSnapshotFiles(SourceCatalogDeclaration catalog, SelectedTableRead selected,
            MetadataObject primary, NativeReadMembers members) throws IOException {
        var identity = selected.identity();
        var nativeMetadata = original(UUID.fromString(identity.formatTableUuid()), identity.location(), primary);
        requireSelected(catalog, selected, primary, nativeMetadata);
        var closure = discoverNative(nativeMetadata, selected.snapshot(), primary, members);
        // SDK + exact original archive positively verified zero live data
        // members. No split can be invented for this real positive snapshot.
        if (closure.dataFiles().isEmpty()) return List.of();
        return IcebergManagedSplit.planAll(catalog, new SchemaTableName(selected.name().schema(),
                selected.name().table()), nativeMetadata, primary, closure.manifestList(), closure.manifests(),
                closure.dataFiles()).stream().map(IcebergManagedSplit.Planned::split).toList();
    }

    @Override public List<ConnectorSplit> planNativeMaterializationSnapshotFiles(SourceCatalogDeclaration catalog,SelectedTableRead selected,
            MetadataObject primary,NativeReadMembers members)throws IOException{
        var identity=selected.identity();var nativeMetadata=original(UUID.fromString(identity.formatTableUuid()),identity.location(),primary);
        requireSelected(catalog,selected,primary,nativeMetadata);
        var closure=discoverNative(nativeMetadata,selected.snapshot(),primary,members);
        if(closure.dataFiles().isEmpty())return List.of();
        return IcebergManagedSplit.planAll(catalog,new SchemaTableName(selected.name().schema(),selected.name().table()),nativeMetadata,
                primary,closure.manifestList(),closure.manifests(),closure.dataFiles(),true).stream().map(IcebergManagedSplit.Planned::split).toList();
    }

    @Override public Map<MetadataReceipt,Map<String,String>> nativeMaterializationPartitions(UUID uuid,String root,long snapshot,
            MetadataObject primary,NativeReadMembers members)throws IOException{
        var nativeMetadata=original(uuid,root,primary);
        var current=nativeMetadata.currentSnapshot();
        if(current==null||current.snapshotId()!=snapshot)throw new IllegalArgumentException("Changed original materialization snapshot");
        var values=new java.util.LinkedHashMap<MetadataReceipt,Map<String,String>>();
        try(var io=new IcebergArchiveClosureFileIO(root,primary,members)){
            var selected=new IcebergRetainedSnapshotClosure.Selection(nativeMetadata.uuid(),root,primary.receipt().uri(),snapshot,current.sequenceNumber());
            var closure=IcebergRetainedSnapshotClosure.verify(selected,io,required->{
                if(io.selected(required.uri()).revision().sizeBytes()!=required.expectedBytes())throw new IllegalArgumentException("Changed original partition file version");
            },ignored->{},content->{
                if(!(content instanceof org.apache.iceberg.DataFile file)||file.specId()!=nativeMetadata.spec().specId())
                    throw new IllegalArgumentException("Original materialization partition evolution/deletes are not qualified");
                var receipt=io.selected(file.location());var partition=IcebergTaskToSplit.exactIdentityPartitionValues(file.partition(),
                        nativeMetadata.spec(),nativeMetadata.schema());
                if(values.putIfAbsent(receipt,partition)!=null)throw new IllegalArgumentException("Duplicate original partition file");
            });
            io.requireComplete();
            if(closure.deleteFiles()!=0||closure.dataFiles()!=values.size())throw new IllegalArgumentException("Incomplete original partition roster");
            return Map.copyOf(values);
        }catch(UncheckedIOException failure){throw failure.getCause();}
    }

    @Override
    public Map<Integer, String> verifyNativeReadMember(UUID tableUuid, String tableRoot, long snapshotId,
            MetadataObject primary, NativeReadMembers members, MetadataReceipt proposed) throws IOException {
        var nativeMetadata = original(tableUuid, tableRoot, primary);
        var closure = discoverNative(nativeMetadata, snapshotId, primary, members);
        if (!closure.dataFiles().contains(proposed)) {
            throw new IllegalArgumentException("The original SDK snapshot does not contain this live data file");
        }
        return exactSnapshotFields(tableUuid, tableRoot, snapshotId, primary);
    }

    @Override
    public Map<Integer,String> verifyNativeReadRoster(UUID uuid,String root,long snapshotId,
            MetadataObject primary,NativeReadMembers members,List<MetadataReceipt> proposed)throws IOException{
        var original=original(uuid,root,primary);
        var closure=discoverNative(original,snapshotId,primary,members);
        // A positive snapshot with no data files still needs the complete, SDK-verified metadata closure.
        if(proposed.size()!=closure.dataFiles().size()
                ||java.util.Set.copyOf(proposed).size()!=proposed.size()
                ||!java.util.Set.copyOf(proposed).equals(java.util.Set.copyOf(closure.dataFiles()))) {
            throw new IllegalArgumentException("Private write did not retain the entire original Native snapshot roster");
        }
        return exactSnapshotFields(uuid,root,snapshotId,primary);
    }

    @Override
    public MaterializationInterval planMaterializationInterval(UUID tableUuid,String tableRoot,
            org.pangrova.connector.api.materialization.SourceRef source,IntervalEndpoint before,IntervalEndpoint target,
            org.pangrova.connector.api.enums.ChangeSetMode mode)throws IOException{
        return IcebergNativeMaterializationInterval.plan(tableUuid,tableRoot,source,before,target,mode);
    }

    @Override
    public void requireFirstSnapshot(UUID tableUuid, String tableRoot, IntervalEndpoint target,
            org.pangrova.connector.api.enums.ChangeSetMode mode, List<String> groupingColumns) throws IOException {
        IcebergNativeMaterializationGrouped.requireFirstSnapshot(tableUuid, tableRoot, target, mode, groupingColumns);
    }

    @Override
    public org.pangrova.connector.api.materialization.AffectedKeyMembership planMaterializationGroupedMembership(
            UUID tableUuid,String tableRoot,org.pangrova.connector.api.materialization.SourceRef source,
            IntervalEndpoint before,IntervalEndpoint target,
            org.pangrova.connector.api.enums.ChangeSetMode mode,List<String> groupingColumns)throws IOException{
        return IcebergNativeMaterializationGrouped.plan(tableUuid,tableRoot,source,before,target,mode,groupingColumns);
    }

    private record NativeClosure(MetadataObject manifestList, List<MetadataObject> manifests,
            List<MetadataReceipt> dataFiles) {}

    private static NativeClosure discoverNative(TableMetadata nativeMetadata, long selectedSnapshot,
            MetadataObject primary, NativeReadMembers members) throws IOException {
        var snapshot = nativeMetadata.currentSnapshot();
        if (snapshot == null || snapshot.snapshotId() != selectedSnapshot) {
            throw new IllegalArgumentException("Native stage changed its exact selected snapshot");
        }
        var leaves = new java.util.LinkedHashMap<String, MetadataReceipt>();
        var seen = new java.util.LinkedHashSet<String>();
        try (var io = new IcebergArchiveClosureFileIO(nativeMetadata.location(), primary, members)) {
            var expectation = new IcebergRetainedSnapshotClosure.Selection(nativeMetadata.uuid(),
                    nativeMetadata.location(), primary.receipt().uri(), snapshot.snapshotId(), snapshot.sequenceNumber());
            var verified = IcebergRetainedSnapshotClosure.verify(expectation, io, required -> {
                if (!seen.add(required.uri()) || io.selected(required.uri()).revision().sizeBytes() != required.expectedBytes()) {
                    throw new IllegalArgumentException("Native archive changed the SDK-selected member");
                }
            }, required -> leaves.put(required.uri(), io.selected(required.uri())));
            io.requireComplete();
            if (verified.deleteFiles() != 0 || verified.dataFiles() != leaves.size()) {
                throw new IllegalArgumentException("Expected an exact native append snapshot with no deletes");
            }
            var list = io.metadata(snapshot.manifestListLocation());
            var manifests = seen.stream().filter(uri -> !uri.equals(primary.receipt().uri())
                            && !uri.equals(snapshot.manifestListLocation()) && !leaves.containsKey(uri))
                    .map(io::metadata).toList();
            if (verified.manifests() != manifests.size()) {
                throw new IllegalArgumentException("Native original manifest roster differs");
            }
            return new NativeClosure(list, manifests, List.copyOf(leaves.values()));
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    @Override
    public org.pangrova.connector.api.metadata.ManagedScalarInput.NativeSelection selectNativeScalarFiles(
            SourceCatalogDeclaration catalog, SelectedTableRead selected, ConnectorReadSelection declaration,
            MetadataObject primary, NativeReadMembers members) throws IOException {
        if (members.memberCount() < 4 || members.memberCount() > MAX_ORIGINAL_MEMBERS) {
            throw new IllegalArgumentException("Scalar input requires one bounded, positive native data closure");
        }
        var identity = selected.identity();
        var nativeMetadata = original(UUID.fromString(identity.formatTableUuid()), identity.location(), primary);
        requireSelected(catalog, selected, primary, nativeMetadata);
        var closure = discoverNative(nativeMetadata, selected.snapshot(), primary, members);
        var files = selectScalarFiles(catalog, selected, declaration, primary,
                closure.manifestList(), closure.manifests(), closure.dataFiles());
        var metadata = new java.util.ArrayList<MetadataReceipt>();
        metadata.add(primary.receipt());
        metadata.add(closure.manifestList().receipt());
        closure.manifests().forEach(m -> metadata.add(m.receipt()));
        return new org.pangrova.connector.api.metadata.ManagedScalarInput.NativeSelection(
                metadata, closure.dataFiles(), files);
    }

    /** Scalar inventory and query split must be traversals of the identical SDK closure. */
    @Override
    public org.pangrova.connector.api.metadata.ManagedScalarInput.Selected selectScalar(
            SourceCatalogDeclaration catalog,
            SelectedTableRead selected,
            ConnectorReadSelection declaration,
            MetadataObject metadata,
            MetadataObject list,
            MetadataObject manifest,
            MetadataReceipt data)
            throws IOException {
        return selectScalarFiles(
                        catalog,
                        selected,
                        declaration,
                        metadata,
                        list,
                        List.of(manifest),
                        List.of(data))
                .get(0);
    }

    @Override
    public List<org.pangrova.connector.api.metadata.ManagedScalarInput.Selected> selectScalarFiles(
            SourceCatalogDeclaration catalog,
            SelectedTableRead selected,
            ConnectorReadSelection declaration,
            MetadataObject metadata,
            MetadataObject list,
            List<MetadataObject> manifests,
            List<MetadataReceipt> dataFiles)
            throws IOException {
        if (!(declaration.handle() instanceof Declaration bound)
                || !bound.receipt().equals(metadata.receipt())
                || !bound.identity().equals(selected.identity())
                || dataFiles.stream().anyMatch(d -> d.revision().sizeBytes() > MAX_FILE_BYTES)) {
            throw new IllegalArgumentException("Missing bounded original managed scalar input");
        }
        var original =
                original(
                        UUID.fromString(bound.identity().formatTableUuid()),
                        bound.identity().location(),
                        metadata);
        if (declaration.snapshotId().orElseThrow() != selected.snapshot()
                || !sourceIdentity(original, metadata.receipt())
                        .equals(declaration.sourceIdentity())
                || !IcebergReadBinder.identity(original, null)
                        .equals(declaration.physicalOwner().orElseThrow().identity())) {
            throw new IllegalArgumentException(
                    "Original scalar declaration or physical table was substituted");
        }
        requireSelected(catalog, selected, metadata, original);
        var planned =
                IcebergManagedSplit.planAll(
                        catalog,
                        new SchemaTableName(selected.name().schema(), selected.name().table()),
                        original,
                        metadata,
                        list,
                        manifests,
                        dataFiles);
        var byUri =
                dataFiles.stream()
                        .collect(java.util.stream.Collectors.toMap(MetadataReceipt::uri, d -> d));
        return planned.stream()
                .map(p -> scalarFile(original, p, byUri.get(p.file().path())))
                .toList();
    }

    private static org.pangrova.connector.api.metadata.ManagedScalarInput.Selected scalarFile(
            TableMetadata original,
            IcebergManagedSplit.Planned planned, MetadataReceipt data) {
        var inventory=planned.file();
        if (!inventory.path().equals(data.uri())
                || !"parquet".equals(inventory.format())
                || inventory.sizeBytes() != data.revision().sizeBytes()) {
            throw new IllegalArgumentException(
                    "Managed scalar source must be one original complete Parquet file");
        }
        return new org.pangrova.connector.api.metadata.ManagedScalarInput.Selected() {
            @Override
            public ConnectorSplit split() { return planned.split(); }
            @Override
            public org.pangrova.connector.api.index.SnapshotDataFile file() {
                return inventory;
            }

            @Override
            public org.pangrova.connector.api.index.ColumnValueReader.RowCursor open(
                    byte[] bytes, List<String> columns) throws IOException {
                if (bytes.length != inventory.sizeBytes()
                        || !Sha256Digests.matchesSha256(bytes, data.sha256())
                        || columns.isEmpty()
                        || columns.stream()
                                .anyMatch(name -> original.schema().findField(name) == null)) {
                    throw new IllegalArgumentException(
                            "Physical scalar input differs from its original file or fields");
                }
                return org.pangrova.connector.iceberg.fs.IcebergColumnProjection.read(
                        new InMemoryInputFile(data.uri(), bytes), original.schema(), columns);
            }
        };
    }

    private static IcebergManagedSplit.Planned plan(
            SourceCatalogDeclaration catalog,
            SelectedTableRead selected,
            MetadataObject metadata,
            MetadataObject manifestList,
            MetadataObject manifest,
            MetadataReceipt data)
            throws IOException {
        var original =
                IcebergPublicationMetadata.read(
                        new InMemoryInputFile(selected.metadata().uri(), metadata.bytes()));
        requireSelected(catalog, selected, metadata, original);
        var name = new SchemaTableName(selected.name().schema(), selected.name().table());
        return IcebergManagedSplit.plan(
                catalog, name, original, metadata, manifestList, manifest, data);
    }

    private static void requireSelected(
            SourceCatalogDeclaration catalog,
            SelectedTableRead selected,
            MetadataObject metadata,
            TableMetadata original) {
        if (!selected.deployment().equals(catalog.deployment())
                || !selected.metadata().equals(metadata.receipt())
                || !catalog.allowedTenants().isEmpty()
                        && !catalog.allowedTenants().contains(selected.tenant())) {
            throw new IllegalArgumentException("Missing selected managed Iceberg declaration");
        }
        var snapshot = original.currentSnapshot();
        if (selected.name().table().contains("$")
                || selected.name().table().isBlank()
                || selected.name().schema().isBlank()
                || !IcebergReadBinder.liveIdentity(original).equals(selected.identity())
                || snapshot == null
                || snapshot.snapshotId() != selected.snapshot()
                || snapshot.schemaId() == null
                || snapshot.schemaId() != original.currentSchemaId()) {
            throw new IllegalArgumentException(
                    "Iceberg scan differs from the original table selection");
        }
    }

    private static void requireHead(TableMetadata original, UUID tableUuid, String tableRoot, long snapshotId,
            Map<Integer, String> fields) {
        var current = original.currentSnapshot();
        if (original.formatVersion() != 2 || !tableUuid.toString().equals(original.uuid())
                || !tableRoot.equals(original.location()) || current == null || current.snapshotId() != snapshotId
                || current.sequenceNumber() <= 0 || current.schemaId() == null
                || current.schemaId() != original.currentSchemaId()) {
            throw new IllegalArgumentException("Managed Iceberg head differs from the selected snapshot");
        }
        var columns = original.schema().columns();
        if (columns.size() != fields.size() || columns.stream().anyMatch(field ->
                field.fieldId() <= 0 || !field.name().equals(fields.get(field.fieldId())))) {
            throw new IllegalArgumentException("Managed Iceberg fields differ from the signed declaration");
        }
    }

    private static String sourceIdentity(TableMetadata original, MetadataReceipt receipt) {
        return sourceIdentity(IcebergReadBinder.identity(original, original.currentSnapshot()), receipt);
    }

    private static String sourceIdentity(String snapshot, MetadataReceipt receipt) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova.iceberg.managed-declaration.v1");
        Sha256Digests.updateUtf8Frame(digest, snapshot);
        Sha256Digests.updateUtf8Frame(digest, receipt.uri());
        Sha256Digests.updateUtf8Frame(digest, receipt.revision().scopeSha256());
        Sha256Digests.updateUtf8Frame(digest, receipt.revision().versionId());
        Sha256Digests.updateUtf8Frame(digest, receipt.sha256());
        return HexFormat.of().formatHex(digest.digest());
    }

    private record GeneratedSnapshot(long id, String identity, PhysicalSourceOwner owner,
            ConnectorReadSchemaIdentity schema) {}

    /** Deliberately not a split selector. A declaration cannot fall through to a live Iceberg scan. */
    private record Declaration(TableIdentity identity, MetadataReceipt receipt, int schema, long sequence,
            Optional<GeneratedSnapshot> physical) implements ConnectorTableHandle {
        @Override
        public Optional<String> generatedSnapshotIdentity(ConnectorReadSelection selected) {
            var proof = physical.orElseThrow(() -> new IllegalStateException("Empty declaration has no generated snapshot"));
            if (selected.handle() != this || selected.snapshotId().orElseThrow() != proof.id()
                    || !selected.physicalOwner().orElseThrow().equals(proof.owner())
                    || !selected.schemaIdentity().orElseThrow().equals(proof.schema())
                    || !selected.sourceIdentity().equals(sourceIdentity(proof.identity(), receipt))) {
                throw new IllegalStateException("Generated snapshot differs from its authorized Iceberg selection");
            }
            return Optional.of(proof.identity());
        }


        @Override public Optional<TableIdentity> tableIdentity() { return Optional.of(identity); }
        @Override public OptionalInt declaredFormatVersion() { return OptionalInt.of(2); }
        @Override public OptionalInt declaredSchemaId() { return OptionalInt.of(schema); }
        @Override public Optional<String> declaredMetadataLocation() { return Optional.of(receipt.uri()); }
        @Override public String toString() { return "IcebergManagedDeclaration"; }
    }
}
