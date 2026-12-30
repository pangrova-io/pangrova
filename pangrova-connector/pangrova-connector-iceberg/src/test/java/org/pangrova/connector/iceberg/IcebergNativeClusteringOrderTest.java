package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.ClusteringMode;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** Pure actual SDK metadata transition; this test never claims Meta authorization or remote custody. */
class IcebergNativeClusteringOrderTest {
    @Test void changesOnlyTheExactClusteringDeclaration() throws Exception {
        try(var catalog=new InMemoryCatalog()) {
            catalog.initialize("lake",Map.of("warehouse","s3://fixture/warehouse"));
            catalog.createNamespace(Namespace.of("db"));
            var schema=new Schema(Types.NestedField.required(1,"id",Types.LongType.get()),
                    Types.NestedField.required(2,"payload",Types.StringType.get()));
            var table=catalog.createTable(TableIdentifier.of("db","docs"),schema,PartitionSpec.unpartitioned(),Map.of("format-version","2","custom","unchanged"));
            table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath(table.location()+"/data/test.parquet")
                    .withFormat(FileFormat.PARQUET).withRecordCount(3).withFileSizeInBytes(32).build()).commit();
            var base=((HasTableOperations)table).operations().current();
            var uuid=UUID.fromString(base.uuid()); var root=base.location(); var original=original(base,base.metadataFileLocation(),"v1");
            var operation=UUID.randomUUID();
            var linear=IcebergNativeClusteringOrder.prepare(uuid,root,original,List.of("id"),ClusteringMode.LINEAR,operation);
            var selected=version(linear.metadataUri(),linear.bytes(),"v2");
            IcebergNativeClusteringOrder.verify(uuid,root,original,selected,List.of("id"),ClusteringMode.LINEAR,operation);
            var actual=IcebergOriginalMetadata.read(uuid,root,selected);
            assertEquals(base.currentSnapshot().snapshotId(),actual.currentSnapshot().snapshotId());
            assertEquals(org.apache.iceberg.SchemaParser.toJson(base.schema()),org.apache.iceberg.SchemaParser.toJson(actual.schema()));
            assertEquals(org.apache.iceberg.PartitionSpecParser.toJson(base.spec()),org.apache.iceberg.PartitionSpecParser.toJson(actual.spec()));
            assertEquals(base.refs(),actual.refs());
            assertEquals("unchanged",actual.properties().get("custom"));assertEquals(1,actual.sortOrder().fields().get(0).sourceId());
            var interleaveOp=UUID.randomUUID();
            var interleave=IcebergNativeClusteringOrder.prepare(uuid,root,selected,List.of("id","payload"),ClusteringMode.INTERLEAVE,interleaveOp);
            var interleaved=version(interleave.metadataUri(),interleave.bytes(),"v3");
            IcebergNativeClusteringOrder.verify(uuid,root,selected,interleaved,List.of("id","payload"),ClusteringMode.INTERLEAVE,interleaveOp);
            assertTrue(IcebergOriginalMetadata.read(uuid,root,interleaved).sortOrder().isUnsorted());
            assertThrows(IllegalArgumentException.class,()->IcebergNativeClusteringOrder.verify(uuid,root,original,selected,List.of("payload"),ClusteringMode.LINEAR,operation));
            assertThrows(IllegalArgumentException.class,()->IcebergNativeClusteringOrder.prepare(uuid,root,original,List.of("id","id"),ClusteringMode.LINEAR,UUID.randomUUID()));
            var corrupt=TableMetadata.buildFrom(actual).setProperties(Map.of("custom","changed")).build();
            var changed=original(corrupt,selected.receipt().uri(),"v4");
            assertThrows(IllegalArgumentException.class,()->IcebergNativeClusteringOrder.verify(uuid,root,original,changed,List.of("id"),ClusteringMode.LINEAR,operation));
        }
    }
    private static MetadataObject original(TableMetadata metadata,String uri,String version){
        var object=new InMemoryOutputFile(uri);TableMetadataParser.write(metadata,object);return version(uri,object.toByteArray(),version);
    }
    private static MetadataObject version(String uri,byte[] bytes,String version){
        var revision=new ExactObjectRevision(StorageType.S3,"a1".repeat(32),java.net.URI.create(uri).getPath().substring(1),version,bytes.length);
        return new MetadataObject(new MetadataReceipt(uri,revision,Sha256Digests.sha256Hex(bytes)),bytes);
    }
}
