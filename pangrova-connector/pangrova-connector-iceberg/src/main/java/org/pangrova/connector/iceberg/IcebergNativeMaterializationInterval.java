package org.pangrova.connector.iceberg;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.PartitionChange;
import org.pangrova.connector.api.materialization.PartitionValue;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.IntervalEndpoint;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.MaterializationInterval;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;

/** Exact native endpoint proof for the original Materialization interval.
 * Independent before/target archives are fully consumed before deriving the
 * actual data delta. Metadata is never resolved through a latest catalog. */
final class IcebergNativeMaterializationInterval {
    private static final int MAX_ANCESTRY=1024;
    private static final Comparator<String> URI_ORDER=org.pangrova.common.text.Utf8Order::compareUnsigned;
    private IcebergNativeMaterializationInterval() {}

    private record Live(MetadataReceipt receipt,PartitionChange partition) {}
    private record Selected(TableMetadata metadata,Map<String,Live> files) {}

    static MaterializationInterval plan(UUID uuid,String root,SourceRef source,IntervalEndpoint before,
            IntervalEndpoint target,ChangeSetMode mode)throws IOException {
        if(!"iceberg".equals(source.connectorId())||before.snapshot()==target.snapshot()
                ||mode!=ChangeSetMode.APPEND_ONLY&&mode!=ChangeSetMode.PARTITION_REPLACE){
            throw new IllegalArgumentException("An actual supported Iceberg interval is required");
        }
        if(before.primary().receipt().revision().provider()!=target.primary().receipt().revision().provider()
                ||!before.primary().receipt().revision().scopeSha256().equals(target.primary().receipt().revision().scopeSha256())
                ||before.primary().receipt().equals(target.primary().receipt())){
            throw new IllegalArgumentException("Original interval provider scope or endpoint changed");
        }
        var budget=SplitPlanningBudget.standard();
        boolean partitioned=mode==ChangeSetMode.PARTITION_REPLACE;
        var prior=select(uuid,root,source,before,partitioned,budget);
        var next=select(uuid,root,source,target,partitioned,budget);
        if(!prior.metadata().schema().sameSchema(next.metadata().schema())
                ||prior.metadata().schema().schemaId()!=next.metadata().schema().schemaId()
                ||!prior.metadata().spec().equals(next.metadata().spec())){
            throw new IllegalArgumentException("Exact source schema or partition spec changed inside interval");
        }
        requireAncestry(prior.metadata().currentSnapshot(),next.metadata(),mode,budget);
        var added=new ArrayList<Live>();var removed=new ArrayList<Live>();
        for(var entry:prior.files().entrySet()){
            var actual=next.files().get(entry.getKey());
            if(!entry.getValue().equals(actual))removed.add(entry.getValue());
        }
        for(var entry:next.files().entrySet()){
            var old=prior.files().get(entry.getKey());
            if(!entry.getValue().equals(old))added.add(entry.getValue());
        }
        if(mode==ChangeSetMode.APPEND_ONLY&&!removed.isEmpty()){
            throw new IllegalArgumentException("The exact source interval removed or changed an existing data object");
        }
        var partitions=new LinkedHashSet<PartitionChange>();
        if(partitioned){for(var file:removed)partitions.add(file.partition());for(var file:added)partitions.add(file.partition());}
        var affected=List.copyOf(partitions);
        var replacement=partitioned?next.files().values().stream().filter(file->partitions.contains(file.partition())).toList():List.<Live>of();
        // Every selected live file comes from the actual SDK closure; changed
        // partitions are exactly those whose immutable live set differs.
        var beforeFiles=receipts(prior.files().values().stream().toList());var targetFiles=receipts(next.files().values().stream().toList());
        var additions=receipts(added);var removals=receipts(removed);var replacementFiles=receipts(replacement);
        return new MaterializationInterval(mode,before.snapshot(),target.snapshot(),beforeFiles,targetFiles,additions,removals,
                affected,replacementFiles,fingerprint(uuid,root,source,mode,before,target,beforeFiles,targetFiles,affected,replacementFiles));
    }

    private static Selected select(UUID uuid,String root,SourceRef source,IntervalEndpoint endpoint,boolean partitioned,
            SplitPlanningBudget budget)throws IOException {
        try(var io=new IcebergArchiveClosureFileIO(root,endpoint.primary(),endpoint.original())){
            var metadata=IcebergPublicationMetadata.read(io,endpoint.primary().receipt().uri());
            var snapshot=metadata.currentSnapshot();
            if(!uuid.toString().equals(metadata.uuid())||!root.equals(metadata.location())||snapshot==null
                    ||snapshot.snapshotId()!=endpoint.snapshot()||!Objects.equals(snapshot.schemaId(),metadata.schema().schemaId())
                    ||metadata.formatVersion()!=2||partitioned&&(metadata.spec().isUnpartitioned()
                    ||metadata.spec().fields().stream().anyMatch(field->!field.transform().isIdentity()))){
                throw new IllegalArgumentException("Original immutable Iceberg endpoint changed source, schema or identity partition shape");
            }
            var live=new TreeMap<String,Live>(URI_ORDER);
            var expected=new IcebergRetainedSnapshotClosure.Selection(metadata.uuid(),root,endpoint.primary().receipt().uri(),snapshot.snapshotId(),snapshot.sequenceNumber());
            var closure=IcebergRetainedSnapshotClosure.verify(expected,io,required->{
                IcebergMaterializationHistory.checkProofBudget(budget);
                if(io.selected(required.uri()).revision().sizeBytes()!=required.expectedBytes())throw new IllegalArgumentException("Changed original member size");
            },ignored->{},content->{
                IcebergMaterializationHistory.checkProofBudget(budget);
                if(!(content instanceof DataFile data)||data.specId()!=metadata.spec().specId())throw new IllegalArgumentException("Original native interval does not support delete files or partition evolution");
                var member=io.selected(data.location());
                var part=partitioned?partition(metadata,source,data):null;
                if(live.putIfAbsent(member.uri(),new Live(member,part))!=null)throw new IllegalArgumentException("Duplicate original live data member");
            });
            io.requireComplete();
            if(closure.deleteFiles()!=0||closure.dataFiles()!=live.size())throw new IllegalArgumentException("Incomplete original native interval endpoint");
            return new Selected(metadata,java.util.Collections.unmodifiableMap(live));
        }catch(UncheckedIOException failure){throw failure.getCause();}
    }

    private static PartitionChange partition(TableMetadata metadata,SourceRef source,ContentFile<?> file){
        var spec=metadata.spec();
        if(file.specId()!=spec.specId())throw new IllegalArgumentException("Changed original identity partition spec");
        var values=new ArrayList<PartitionValue>();
        var type=spec.partitionType();
        for(int i=0;i<spec.fields().size();i++){
            var field=type.fields().get(i);String name=metadata.schema().findColumnName(spec.fields().get(i).sourceId());
            if(name==null)throw new IllegalArgumentException("Original partition field no longer belongs to source");
            var value=file.partition().get(i,field.type().typeId().javaClass());
            values.add(new PartitionValue(name,IcebergMaterializationPartitionLiterals.render(field,value,source)));
        }
        return new PartitionChange(values);
    }

    private static void requireAncestry(Snapshot before,TableMetadata target,ChangeSetMode mode,SplitPlanningBudget budget){
        var expected=target.snapshot(before.snapshotId());
        if(expected==null||expected.sequenceNumber()!=before.sequenceNumber()
                ||!Objects.equals(expected.schemaId(),before.schemaId())||!Objects.equals(expected.parentId(),before.parentId())
                ||!Objects.equals(expected.manifestListLocation(),before.manifestListLocation())){
            throw new IllegalArgumentException("Target no longer contains exact original BEFORE snapshot");
        }
        int visited=0;Snapshot current=target.currentSnapshot();
        while(current.snapshotId()!=before.snapshotId()){
            IcebergMaterializationHistory.checkProofBudget(budget);
            if(++visited>MAX_ANCESTRY||current.sequenceNumber()<=before.sequenceNumber()
                    ||!Objects.equals(current.schemaId(),before.schemaId())||current.parentId()==null
                    ||mode==ChangeSetMode.APPEND_ONLY&&!"append".equals(current.operation())
                    ||mode==ChangeSetMode.PARTITION_REPLACE&&!java.util.Set.of("append","overwrite","replace","delete").contains(current.operation())){
                throw new IllegalArgumentException("Original snapshot interval is not the requested complete ancestry");
            }
            var parent=target.snapshot(current.parentId());
            if(parent==null||parent.sequenceNumber()>=current.sequenceNumber())throw new IllegalArgumentException("Missing original snapshot parent");
            current=parent;
        }
    }

    private static List<MetadataReceipt> receipts(List<Live> files){return files.stream().map(Live::receipt).toList();}

    private static String fingerprint(UUID uuid,String root,SourceRef source,ChangeSetMode mode,IntervalEndpoint before,IntervalEndpoint target,
            List<MetadataReceipt> beforeFiles,List<MetadataReceipt> targetFiles,List<PartitionChange> partitions,List<MetadataReceipt> replacement)throws IOException{
        var bytes=new ByteArrayOutputStream();
        try(var out=new DataOutputStream(bytes)){
            text(out,"PANGROVA-META-NATIVE-MATERIALIZATION-INTERVAL-V17");text(out,uuid.toString());text(out,root);text(out,source.connectorId());
            text(out,source.catalog());text(out,source.schema());text(out,source.table());text(out,mode.name());
            out.writeLong(before.snapshot());receipt(out,before.primary().receipt());out.writeLong(target.snapshot());receipt(out,target.primary().receipt());
            roster(out,beforeFiles);roster(out,targetFiles);out.writeInt(partitions.size());
            for(var partition:partitions){out.writeInt(partition.values().size());for(var field:partition.values()){
                text(out,field.column());out.writeBoolean(field.literal()!=null);if(field.literal()!=null)text(out,field.literal());
            }}
            roster(out,replacement);
        }
        return Sha256Digests.sha256Hex(bytes.toByteArray());
    }
    private static void roster(DataOutputStream out,List<MetadataReceipt> values)throws IOException{out.writeInt(values.size());for(var value:values)receipt(out,value);}
    private static void receipt(DataOutputStream out,MetadataReceipt value)throws IOException{
        var ref=value.revision();text(out,value.uri());text(out,ref.provider().name());text(out,ref.scopeSha256());text(out,ref.objectKey());
        text(out,ref.versionId());out.writeLong(ref.sizeBytes());text(out,value.sha256());
    }
    private static void text(DataOutputStream out,String value)throws IOException{var bytes=value.getBytes(StandardCharsets.UTF_8);out.writeInt(bytes.length);out.write(bytes);}
}
