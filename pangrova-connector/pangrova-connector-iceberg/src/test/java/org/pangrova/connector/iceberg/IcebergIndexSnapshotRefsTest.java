package org.pangrova.connector.iceberg;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIndexSnapshotRefs;
import java.util.Map;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

/** SDK metadata tests only; these do not issue a storage credential or simulate a successful catalog CAS. */
class IcebergIndexSnapshotRefsTest {
    @Test void tagThenUntagOnlyOriginalAttemptWithUnchangedRowSnapshot()throws Exception{
        try(var catalog=new InMemoryCatalog()){
            catalog.initialize("lake",Map.of("warehouse","s3://fixture/warehouse"));catalog.createNamespace(Namespace.of("ns"));
            var table=catalog.createTable(TableIdentifier.of("ns","docs"),new Schema(Types.NestedField.required(1,"id",Types.LongType.get())),
                    PartitionSpec.unpartitioned(),Map.of("format-version","2"));
            table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath(table.location()+"/data/a.parquet")
                    .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(32).build()).commit();
            var base=((HasTableOperations)table).operations().current();String uri=base.metadataFileLocation();
            var o=new InMemoryOutputFile(uri);TableMetadataParser.write(base,o);
            var original=version(uri,o.toByteArray(),"original-1");var owner=new ManagedIndexSnapshotRefs.Owner(
                    UUID.fromString(base.uuid()),base.location(),UUID.randomUUID(),2,"actual-attempt-3",base.currentSnapshot().snapshotId());
            assertFalse(IcebergIndexSnapshotRefs.present(owner,base));
            var added=IcebergIndexSnapshotRefs.prepare(owner,original,true,UUID.randomUUID()).orElseThrow();
            var attached=version(added.uri(),added.bytes(),"retained-2");
            IcebergIndexSnapshotRefs.verify(owner,original,attached,true);
            assertTrue(IcebergIndexSnapshotRefs.prepare(owner,attached,true,UUID.randomUUID()).isEmpty());
            assertTrue(IcebergIndexSnapshotRefs.exact(java.util.List.of(owner),attached));
            var second=new ManagedIndexSnapshotRefs.Owner(owner.tableUuid(),owner.root(),owner.index(),owner.generation()+1,"second",owner.snapshot());
            var next=IcebergIndexSnapshotRefs.prepare(second,attached,true,UUID.randomUUID()).orElseThrow();
            var two=version(next.uri(),next.bytes(),"two-real-tags");
            assertFalse(IcebergIndexSnapshotRefs.exact(java.util.List.of(owner),two));
            assertTrue(IcebergIndexSnapshotRefs.exact(java.util.List.of(owner,second),two));
            var object=(com.fasterxml.jackson.databind.node.ObjectNode)org.apache.iceberg.util.JsonUtil.mapper().readTree(added.bytes());
            var history=(com.fasterxml.jackson.databind.node.ArrayNode)object.get("metadata-log");
            assertTrue(history.size()>=2);history.remove(0);
            var wrongHistory=version(added.uri(),org.apache.iceberg.util.JsonUtil.mapper().writeValueAsBytes(object),"wrong-history");
            assertThrows(IllegalArgumentException.class,()->IcebergIndexSnapshotRefs.verify(owner,original,wrongHistory,true));
            var foreign=new ManagedIndexSnapshotRefs.Owner(owner.tableUuid(),owner.root(),owner.index(),owner.generation(),"foreign",owner.snapshot());
            assertFalse(IcebergIndexSnapshotRefs.present(foreign,IcebergOriginalMetadata.read(owner.tableUuid(),owner.root(),attached)));
            assertThrows(IllegalArgumentException.class,()->IcebergIndexSnapshotRefs.verify(foreign,original,attached,true));
            var removal=IcebergIndexSnapshotRefs.prepare(owner,attached,false,UUID.randomUUID()).orElseThrow();
            var detached=version(removal.uri(),removal.bytes(),"released-3");
            IcebergIndexSnapshotRefs.verify(owner,attached,detached,false);
            assertThrows(IllegalArgumentException.class,()->IcebergIndexSnapshotRefs.verify(owner,original,detached,true));
        }
    }
    static MetadataObject version(String uri,byte[] bytes,String version){
        var digest=Sha256Digests.sha256Hex(bytes);var rev=new ExactObjectRevision(StorageType.S3,"a1".repeat(32),
                java.net.URI.create(uri).getPath().substring(1),version,bytes.length);
        return new MetadataObject(new MetadataReceipt(uri,rev,digest),bytes);
    }
}
