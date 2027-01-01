package org.pangrova.protocol.catalog;

import io.substrait.proto.Plan;
import org.pangrova.protocol.rest.task.IcebergOriginalReadWire;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.TaskRequest;
import java.util.List;
import java.util.UUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergIdentityAppendRosterTest {
    @Test void originalSingleTaskKeepsEveryPartitionAndAllRepeatedRows() throws Exception {
        var task=task(17,23,17);
        var roster=IcebergIdentityAppendRoster.fromTask(task,0,1,1000,"id");
        assertThat(roster.tuples()).containsExactly(new IcebergIdentityAppendRoster.Tuple(17L,2),
                new IcebergIdentityAppendRoster.Tuple(23L,1));
        assertThat(IcebergIdentityAppendRoster.decode(roster.encode())).isEqualTo(roster);
        var base=base(task);var allocation=base.withIdentityPartitions(roster);
        assertThat(allocation.seal()).isEqualTo(base.seal());
        assertThat(allocation).isNotEqualTo(base);
        assertThat(allocation.allocationSha256()).isNotEqualTo(base.allocationSha256());
        assertThat(allocation.uris()).hasSize(2).doesNotHaveDuplicates().doesNotContain(base.uri());
        var objects=allocation.uris().stream().map(uri -> object(allocation,uri)).toList();
        var receipt=IcebergPartitionAppendReceipt.issued(allocation,objects,List.of(new byte[]{'[',']'},new byte[]{'[',']'}));
        var reopened=IcebergPartitionAppendReceipt.decode(receipt.encode());
        reopened.requireAllocation(allocation);
        assertThat(reopened.objects()).isEqualTo(objects);
        var journal=new CatalogWriteObjectReservation.Plan(allocation.executionId(),"d".repeat(64),allocation.deployment(),
                allocation.tenant(),allocation.schema(),allocation.table(),UUID.randomUUID(),allocation.tableUuid(),
                allocation.baseSnapshot(),allocation.provider(),allocation.scope());
        assertThat(IcebergAppendWinner.receipts(journal,allocation.outputHandleSha256(),List.of(receipt.encode())).keySet())
                .containsExactlyInAnyOrderElementsOf(allocation.uris());
        assertThatThrownBy(()->reopened.requireAllocation(base)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->IcebergPartitionAppendReceipt.issued(allocation,List.of(objects.get(1),objects.get(0)),
                List.of(new byte[]{'[',']'},new byte[]{'[',']'}))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->IcebergPartitionAppendReceipt.issued(allocation,List.of(objects.get(0)),
                List.of(new byte[]{'[',']'}))).isInstanceOf(IllegalArgumentException.class);
        var changed=base.withIdentityPartitions(new IcebergIdentityAppendRoster(0,1,1000,
                List.of(new IcebergIdentityAppendRoster.Tuple(17L,1),new IcebergIdentityAppendRoster.Tuple(23L,2))));
        assertThatThrownBy(()->reopened.requireAllocation(changed)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->IcebergIdentityAppendRoster.fromTask(task,0,1,1000,"other"))
                .isInstanceOf(IllegalArgumentException.class);
        var request=IcebergOriginalReadWire.request(allocation);
        assertThat(request.hasIdentityPartitionAllocationSha256()).isTrue();
        assertThat(IcebergOriginalReadWire.request(base).hasIdentityPartitionAllocationSha256()).isFalse();
        assertThatThrownBy(()->IcebergOriginalReadWire.require(request.toBuilder().setCdcParent(true).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test void nullIsNotZeroAndBoundsNeverReturnAPartialRoster() throws Exception {
        var old=base(task(0));
        var roster=new IcebergIdentityAppendRoster(0,7,1000,List.of(
                new IcebergIdentityAppendRoster.Tuple(null,1),new IcebergIdentityAppendRoster.Tuple(0L,1)));
        assertThat(old.withIdentityPartitions(roster).uris()).doesNotHaveDuplicates();
        var corrupted=roster.encode();corrupted[24]=1;
        assertThatThrownBy(()->IcebergIdentityAppendRoster.decode(corrupted)).isInstanceOf(IllegalArgumentException.class);
        var many=java.util.stream.LongStream.rangeClosed(0,IcebergIdentityAppendRoster.MAX_FILES).toArray();
        assertThatThrownBy(()->IcebergIdentityAppendRoster.fromTask(task(many),0,1,1000,"id"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static IcebergIssuedWrite base(TaskRequest task) {
        return new IcebergIssuedWrite(CanonicalTaskAdmissionSeals.create(task),
                new SourceCatalogDeployment("lake","incarnation",5),"tenant","sales","orders",UUID.randomUUID(),-1,
                StorageType.S3,new CatalogObjectMembership.Scope("b".repeat(64),"s3://bucket/warehouse/orders"),"a".repeat(64));
    }
    private static CatalogObjectMembership.ExactReceipt object(IcebergIssuedWrite owner,String uri) {
        return new CatalogObjectMembership.ExactReceipt(uri,new ExactObjectRevision(StorageType.S3,
                owner.scope().namespaceId(),java.net.URI.create(uri).getRawPath().substring(1),"version",23),"f".repeat(64));
    }
    private static TaskRequest task(long... values) throws Exception {
        var original=IcebergWriteTaskContractTest.task(1);
        var plan=Plan.parseFrom(original.getSubstraitPlan()).toBuilder();
        var table=plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getReadBuilder().getVirtualTableBuilder();
        table.clearExpressions();
        for(long v:values) table.addExpressionsBuilder().addFieldsBuilder().getLiteralBuilder().setI64(v);
        var bytes=plan.build().toByteString();
        return original.toBuilder().setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).build();
    }
}
