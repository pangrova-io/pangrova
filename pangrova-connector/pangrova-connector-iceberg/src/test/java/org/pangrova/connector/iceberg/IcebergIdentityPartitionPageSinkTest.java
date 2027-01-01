package org.pangrova.connector.iceberg;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.batch.api.page.Page;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.write.IcebergPageSink;
import org.pangrova.connector.iceberg.write.IcebergWriteContext;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergIdentityAppendRoster;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the actual Parquet writer, official DataFile partition tuple and an SDK reopened snapshot.
 * No provider or release qualification is inferred from this in-memory FileIO unit test. */
class IcebergIdentityPartitionPageSinkTest {
    @Test void officialSdkAppendsOneReservedParquetPerTypedPartitionAndRecoversEveryOccurrence() throws Exception {
        var schema=new Schema(Types.NestedField.required(1,"id",Types.LongType.get()));
        try(var catalog=new InMemoryCatalog()){
            catalog.initialize("lake",Map.of("warehouse","s3://bucket/warehouse"));
            catalog.createNamespace(Namespace.of("db"));
            var id=TableIdentifier.of("db","events");
            var table=(BaseTable)catalog.createTable(id,schema,PartitionSpec.builderFor(schema).identity("id").build());
            var current=table.operations().current();
            var layout=IcebergIdentityAppendLayout.of(current.schema(),current.spec());
            var roster=new IcebergIdentityAppendRoster(layout.specId(),layout.sourceId(),layout.fieldId(),
                    List.of(new IcebergIdentityAppendRoster.Tuple(17L,2),new IcebergIdentityAppendRoster.Tuple(23L,1)));
            var allocation=allocation(current,roster);
            var handle=IcebergTableHandleFactory.outputFromMetadata("db","events",current,current.schema());
            var context=new IcebergWriteContext(table,current.schema(),"db","events");
            try(var sink=new IcebergPageSink(context,allocation)) {
                sink.appendPage(page(17,23,17));
                var files=IcebergFragmentParser.committedOriginalDataFiles(current.spec(),handle,sink.finishWithMetadata(),
                        IcebergPublicationOperation.APPEND);
                assertThat(files).hasSize(2);
                assertThat(files.stream().map(f -> layout.requireFile(allocation,roster,f)).toList())
                        .containsExactlyInAnyOrderElementsOf(roster.tuples());
                var append=table.newAppend();
                for(DataFile file:files) {
                    assertThat(table.io().newInputFile(file.location()).getLength()).isEqualTo(file.fileSizeInBytes());
                    append.appendFile(file);
                }
                append.commit();
            }
            var reopened=catalog.loadTable(id);
            assertThat(reopened.currentSnapshot()).isNotNull();
            try(var records=IcebergGenerics.read(reopened).build()) {
                var ids=new ArrayList<Long>();
                records.forEach(row -> ids.add((Long)row.getField("id")));
                assertThat(ids).containsExactlyInAnyOrder(17L,23L,17L);
            }
            try(var sink=new IcebergPageSink(context,allocation(current,roster))) {
                assertThatThrownBy(()->sink.appendPage(page(99))).isInstanceOf(IllegalStateException.class);
                sink.abort();
            }
            try(var sink=new IcebergPageSink(context,allocation(current,roster))) {
                sink.appendPage(page(17));
                assertThatThrownBy(sink::finishWithMetadata).isInstanceOf(IllegalStateException.class);
                sink.abort();
            }
        }
    }

    private static Page page(long... values) {
        return new Page(List.of("id"),java.util.Arrays.stream(values).mapToObj(v -> TypedRow.of(Map.of("id",new ColumnValue.LongValue(v)))).toList());
    }

    private static IcebergIssuedWrite allocation(org.apache.iceberg.TableMetadata meta,IcebergIdentityAppendRoster roster) {
        var seal=TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCanonicalRequestChecksum(ProtocolChecksums.sha256(UUID.randomUUID().toString().getBytes(java.nio.charset.StandardCharsets.US_ASCII))).setDeadlineEpochMs(4_102_444_800_000L);
        var attempt=seal.getAttemptBuilder().setTaskId("q.0").setQueryOrJobId("q").setPlanEpoch(1)
                .setControlEpoch(1).setFencingToken(1L<<32|1L);
        attempt.getExecutionOwnerBuilder().setOwnerId("coordinator").setOwnerIncarnation("one").setFencingToken(1);
        attempt.getWorkerExecutionIdentityBuilder().setAdmissionDomainId("12345678-1234-4234-9234-123456789000")
                .setIncarnationId("12345678-1234-4234-9234-123456789001");
        return new IcebergIssuedWrite(seal.build(),new SourceCatalogDeployment("lake","i",1),"tenant","db","events",
                UUID.fromString(meta.uuid()),-1,StorageType.S3,new CatalogObjectMembership.Scope("a".repeat(64),meta.location()),
                "b".repeat(64)).withIdentityPartitions(roster);
    }
}
