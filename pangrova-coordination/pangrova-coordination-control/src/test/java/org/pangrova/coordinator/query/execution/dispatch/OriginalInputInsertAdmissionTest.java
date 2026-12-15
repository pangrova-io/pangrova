package org.pangrova.coordinator.query.execution.dispatch;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobSlice;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class OriginalInputInsertAdmissionTest {
    @Test
    void resolutionMustReturnTheRequestedCellAndByteRangeForTheSameOwner() {
        var admission = new OriginalInputInsertAdmission("query", "tenant",
                new QualifiedTableName("lake", "default", "frames"), new NativeOriginalInputLimits(1, 64, 64, 1),
                new RetainedMediaCell("image", 4, 3, 29, 7, 2, 8));
        var selection = LanceBlobSelection.newBuilder().setFieldName("image").setPartitionId(4)
                .setPhysicalOffset(3).setStableRowId(29).setFieldId(7)
                .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder().setTenantId("tenant")).build();
        var input = OriginalArrowRetainedMediaInput.newBuilder().setSelection(selection).setDestinationColumn("image")
                .setExecutionId("query").setRangeOffset(2).setRangeLength(8).build();
        assertThat(admission.withResolvedMedia(input).resolvedMedia()).contains(input);
        for (var other : java.util.List.of(
                input.toBuilder().setRangeOffset(3),
                input.toBuilder().setSelection(selection.toBuilder().setStableRowId(30)),
                input.toBuilder().setSelection(selection.toBuilder().setAcceptedSnapshot(
                        selection.getAcceptedSnapshot().toBuilder().setTenantId("other"))))) {
            assertThatIllegalArgumentException().isThrownBy(() -> admission.withResolvedMedia(other.build()));
        }
    }

    @Test
    void logicalSliceRequiresTheExactAcceptedVersionAndStableRow() {
        var admission = new OriginalInputInsertAdmission("query", "tenant",
                new QualifiedTableName("lake", "default", "frames"), new NativeOriginalInputLimits(1, 64, 64, 1),
                new BlobSlice("image", 4, 29, 2, 8, 1));
        var snapshot = AcceptedSourceSnapshotRef.newBuilder().setTenantId("tenant").setVersion(4).build();
        var selection = LanceBlobSelection.newBuilder().setFieldName("image").setPartitionId(1)
                .setPhysicalOffset(3).setStableRowId(29).setFieldId(7).setAcceptedSnapshot(snapshot).build();
        var input = OriginalArrowRetainedMediaInput.newBuilder().setSelection(selection).setDestinationColumn("image")
                .setExecutionId("query").setRangeOffset(2).setRangeLength(8).build();
        assertThat(admission.withResolvedMedia(input).resolvedMedia()).contains(input);
        for (var other : java.util.List.of(
                input.toBuilder().setRangeLength(7), input.toBuilder().setDestinationColumn("other"),
                input.toBuilder().setSelection(selection.toBuilder().setStableRowId(30)),
                input.toBuilder().setSelection(selection.toBuilder().setAcceptedSnapshot(
                        snapshot.toBuilder().setVersion(5))))) {
            assertThatIllegalArgumentException().isThrownBy(() -> admission.withResolvedMedia(other.build()));
        }
    }
}
