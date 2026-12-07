package org.pangrova.coordinator.query.execution.dispatch.dag;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IndexEvalHintDetail;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.PartitionValue;
import org.pangrova.protocol.v2.RequiredSubfields;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.SchemaEvolution;

import static org.assertj.core.api.Assertions.assertThat;

class NativePartitionReadPlannerTest {

    private static FileSplitDetail.Builder ordinaryDetail() {
        return FileSplitDetail.newBuilder()
                .setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                .setScanPartition(ScanPartitionDetail.newBuilder()
                        .setPartitionId(3)
                        .setPhysicalRows(7)
                        .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder()
                                .setMembershipId("a".repeat(64))
                                .setExactRevisionScopeSha256(ByteString.copyFrom(new byte[32]))));
    }

    private static DataSplit.Builder ordinarySplit() {
        return DataSplit.newBuilder()
                .setConnectorId("lance")
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake"))
                .setFileDetail(ordinaryDetail());
    }

    private static DataSplit withDetail(FileSplitDetail.Builder detail) {
        return ordinarySplit().setFileDetail(detail).build();
    }

    @Test
    void admitsAnOrdinaryUnplannedLanceSplitWithItsExactRevisionScope() {
        assertThat(NativePartitionReadPlanner.eligible(ordinarySplit().build())).isTrue();
    }

    @Test
    void leavesScopeLessOrdinaryLanceSnapshotsOnTheExistingSplitContract() {
        var scopeLess = withDetail(ordinaryDetail().setScanPartition(
                ordinaryDetail().getScanPartition().toBuilder()
                        .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder()
                                .setMembershipId("a".repeat(64)))));
        assertThat(NativePartitionReadPlanner.eligible(scopeLess)).isFalse();
    }

    @Test
    void refusesASplitThatAlreadyCarriesExactReceipts() {
        var planned = withDetail(ordinaryDetail().setScanPartition(
                ordinaryDetail().getScanPartition().toBuilder()
                        .setExactReadReceipts(LancePartitionReadReceipts.newBuilder())));
        assertThat(NativePartitionReadPlanner.eligible(planned)).isFalse();
    }

    @Test
    void refusesIndexEvaluatedSchemaEvolvedAndSubfieldSplits() {
        assertThat(NativePartitionReadPlanner.eligible(
                withDetail(ordinaryDetail().addIndexEvalHints(IndexEvalHintDetail.newBuilder())))).isFalse();
        assertThat(NativePartitionReadPlanner.eligible(
                withDetail(ordinaryDetail().setSchemaEvolution(SchemaEvolution.newBuilder())))).isFalse();
        assertThat(NativePartitionReadPlanner.eligible(
                withDetail(ordinaryDetail().putRequiredSubfields("column", RequiredSubfields.getDefaultInstance()))))
                .isFalse();
        assertThat(NativePartitionReadPlanner.eligible(
                withDetail(ordinaryDetail().setSchemaDescriptorRef(4)))).isFalse();
    }

    @Test
    void refusesPartitionedAnotherConnectorAndUnboundSplits() {
        assertThat(NativePartitionReadPlanner.eligible(
                ordinarySplit().addPartitionValues(PartitionValue.newBuilder()).build())).isFalse();
        assertThat(NativePartitionReadPlanner.eligible(
                ordinarySplit().setConnectorId("paimon").build())).isFalse();
        assertThat(NativePartitionReadPlanner.eligible(
                ordinarySplit().clearCatalog().build())).isFalse();
        assertThat(NativePartitionReadPlanner.eligible(withDetail(ordinaryDetail().setScanPartition(
                ScanPartitionDetail.newBuilder().setPartitionId(3))))).isFalse();
    }
}
