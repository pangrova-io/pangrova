package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.PartitionChange;
import org.pangrova.connector.api.materialization.PartitionValue;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.IntervalEndpoint;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.NativeReadMembers;

import java.io.IOException;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK Parquet/Avro/metadata closure fixture; no live cloud or Worker qualification claim. */
class IcebergNativeMaterializationIntervalTest {
    private static final Schema SCHEMA=new Schema(Types.NestedField.required(1,"id",Types.LongType.get()),
            Types.NestedField.required(2,"region",Types.StringType.get()));
    private static final SourceRef SOURCE=new SourceRef("iceberg","lake","sales","orders");
    private static final String TEST_SCOPE="12".repeat(32);

    @Test
    void exactAppendUsesOnlyNewOriginalDataVersionsAndRejectsChangedBeforeVersion()throws Exception{
        try(var catalog=catalog()){
            var table=table(catalog,PartitionSpec.unpartitioned());
            var first=write(table,"first","eu",1,1);table.newFastAppend().appendFile(first).commit();
            var before=endpoint(table);
            var second=write(table,"next","us",2,3);table.newFastAppend().appendFile(second).commit();
            var third=write(table,"third","eu",4);table.newFastAppend().appendFile(third).commit();
            var target=endpoint(table);var uuid=UUID.fromString(table.operations().current().uuid());
            var delta=IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,before,target,ChangeSetMode.APPEND_ONLY);
            assertThat(delta.beforeFiles()).extracting(MetadataReceipt::uri).containsExactly(first.location());
            assertThat(delta.targetFiles()).extracting(MetadataReceipt::uri).containsExactlyInAnyOrder(first.location(),second.location(),third.location());
            assertThat(delta.added()).extracting(MetadataReceipt::uri).containsExactlyInAnyOrder(second.location(),third.location());
            assertThat(delta.removed()).isEmpty();assertThat(delta.changedPartitions()).isEmpty();
            assertThat(IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,before,target,ChangeSetMode.APPEND_ONLY).fingerprint()).isEqualTo(delta.fingerprint());
            var changed=new IntervalEndpoint(before.snapshot(),before.primary(),new NativeReadMembers(){
                @Override public long memberCount(){return before.original().memberCount();}
                @Override public MetadataReceipt member(String uri)throws IOException{
                    var actual=before.original().member(uri);if(!uri.equals(first.location()))return actual;
                    var ref=actual.revision();return new MetadataReceipt(uri,new ExactObjectRevision(ref.provider(),ref.scopeSha256(),ref.objectKey(),"other-original-version",ref.sizeBytes()),actual.sha256());
                }
                @Override public MetadataObject metadata(MetadataReceipt receipt,long bytes)throws IOException{return before.original().metadata(receipt,bytes);}
            });
            assertThatThrownBy(()->IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,changed,target,ChangeSetMode.APPEND_ONLY))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void exactPartitionReplacementRetainsEveryLiveFileOfChangedPartition()throws Exception{
        try(var catalog=catalog()){
            var table=table(catalog,PartitionSpec.builderFor(SCHEMA).identity("region").build());
            var old=write(table,"old","eu",1);var sibling=write(table,"same-partition","eu",2);var untouched=write(table,"untouched","us",7);
            table.newFastAppend().appendFile(old).appendFile(sibling).appendFile(untouched).commit();
            var before=endpoint(table);var newest=write(table,"replacement","eu",3,3);
            table.newOverwrite().deleteFile(old).addFile(newest).commit();
            var target=endpoint(table);var uuid=UUID.fromString(table.operations().current().uuid());
            var delta=IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,before,target,ChangeSetMode.PARTITION_REPLACE);
            assertThat(delta.removed()).extracting(MetadataReceipt::uri).containsExactly(old.location());
            assertThat(delta.added()).extracting(MetadataReceipt::uri).containsExactly(newest.location());
            assertThat(delta.changedPartitions()).containsExactly(new PartitionChange(List.of(new PartitionValue("region","'eu'"))));
            assertThat(delta.replacementFiles()).extracting(MetadataReceipt::uri).containsExactlyInAnyOrder(sibling.location(),newest.location());
            assertThatThrownBy(()->IcebergNativeMaterializationInterval.plan(uuid,table.location(),SOURCE,before,target,ChangeSetMode.APPEND_ONLY))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void originalPartitionDeletionMayRetractAGroupWithoutReplacementAndLaterMoveIntoAnotherGroup() throws Exception {
        try (var catalog = catalog()) {
            var table = table(catalog, PartitionSpec.builderFor(SCHEMA).identity("region").build());
            var removed = write(table, "removed", "eu", 1);
            var remaining = write(table, "remaining", "us", 2);
            table.newFastAppend().appendFile(removed).appendFile(remaining).commit();
            var before = endpoint(table);
            table.newDelete().deleteFile(removed).commit();
            var deleted = endpoint(table);
            var uuid = UUID.fromString(table.operations().current().uuid());
            var delta = IcebergNativeMaterializationInterval.plan(uuid, table.location(), SOURCE, before, deleted,
                    ChangeSetMode.PARTITION_REPLACE);
            assertThat(delta.removed()).extracting(MetadataReceipt::uri).containsExactly(removed.location());
            assertThat(delta.added()).isEmpty();
            assertThat(delta.changedPartitions()).containsExactly(
                    new PartitionChange(List.of(new PartitionValue("region", "'eu'"))));
            assertThat(delta.replacementFiles()).isEmpty();
            assertThat(delta.targetFiles()).extracting(MetadataReceipt::uri).containsExactly(remaining.location());

            var moved = write(table, "new-location", "o'h", 1, 3);
            table.newFastAppend().appendFile(moved).commit();
            var target = endpoint(table);
            var twoCommits = IcebergNativeMaterializationInterval.plan(uuid, table.location(), SOURCE, before, target,
                    ChangeSetMode.PARTITION_REPLACE);
            assertThat(twoCommits.changedPartitions()).containsExactly(
                    new PartitionChange(List.of(new PartitionValue("region", "'eu'"))),
                    new PartitionChange(List.of(new PartitionValue("region", "'o''h'"))));
            assertThat(twoCommits.removed()).extracting(MetadataReceipt::uri).containsExactly(removed.location());
            assertThat(twoCommits.added()).extracting(MetadataReceipt::uri).containsExactly(moved.location());
            assertThat(twoCommits.replacementFiles()).extracting(MetadataReceipt::uri)
                    .containsExactly(moved.location());
            assertThat(twoCommits.targetFiles()).extracting(MetadataReceipt::uri)
                    .containsExactlyInAnyOrder(remaining.location(), moved.location());
        }
    }

    private static InMemoryCatalog catalog(){
        var catalog=new InMemoryCatalog();catalog.initialize("lake",Map.of("warehouse","s3://bucket/lake"));catalog.createNamespace(Namespace.of("sales"));return catalog;
    }
    private static BaseTable table(InMemoryCatalog catalog,PartitionSpec spec){
        return (BaseTable)catalog.createTable(TableIdentifier.of("sales","orders"),SCHEMA,spec,Map.of("format-version","2"));
    }
    private static DataFile write(BaseTable table,String name,String region,long...ids)throws Exception{
        var record=GenericRecord.create(table.schema());record.setField("id",ids[0]);record.setField("region",region);
        var partition=new PartitionKey(table.spec(),table.schema());partition.partition(record);
        var writer=Parquet.writeData(table.io().newOutputFile(table.location()+"/data/"+name+".parquet"))
                .schema(table.schema()).withSpec(table.spec()).withPartition(partition).createWriterFunc(GenericParquetWriter::create).build();
        try(writer){for(long id:ids){var row=GenericRecord.create(table.schema());row.setField("id",id);row.setField("region",region);writer.write(row);}}
        return writer.toDataFile();
    }
    private static IntervalEndpoint endpoint(BaseTable table)throws Exception{
        var meta=table.operations().current();var snapshot=meta.currentSnapshot();var members=new LinkedHashMap<String,MetadataObject>();
        var primary=read(table,meta.metadataFileLocation());members.put(primary.receipt().uri(),primary);
        members.put(snapshot.manifestListLocation(),read(table,snapshot.manifestListLocation()));
        for(var manifest:snapshot.allManifests(table.io()))members.put(manifest.path(),read(table,manifest.path()));
        try(var files=table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()){
            for(var file:files){assertThat(file.deletes()).isEmpty();String uri=file.file().location();members.put(uri,read(table,uri));}
        }
        var roster=Map.copyOf(members);
        return new IntervalEndpoint(snapshot.snapshotId(),primary,new NativeReadMembers(){
            @Override public long memberCount(){return roster.size();}
            @Override public MetadataReceipt member(String uri)throws IOException{return require(uri).receipt();}
            @Override public MetadataObject metadata(MetadataReceipt receipt,long bound)throws IOException{
                var body=require(receipt.uri());if(!body.receipt().equals(receipt)||body.receipt().revision().sizeBytes()>bound)throw new IOException("Changed original fixture member");return body;
            }
            private MetadataObject require(String uri)throws IOException{var found=roster.get(uri);if(found==null)throw new IOException("Missing exact fixture member");return found;}
        });
    }
    private static MetadataObject read(BaseTable table,String uri)throws IOException{
        try(var input=table.io().newInputFile(uri).newStream()){
            byte[] bytes=input.readAllBytes();String sha=Sha256Digests.sha256Hex(bytes);
            var ref=new ExactObjectRevision(StorageType.S3,TEST_SCOPE,URI.create(uri).getRawPath().substring(1),"fixture-"+sha,bytes.length);
            return new MetadataObject(new MetadataReceipt(uri,ref,sha),bytes);
        }
    }
}
