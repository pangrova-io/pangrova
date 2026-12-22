package org.pangrova.coordinator.query.execution.dispatch;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobSlice;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell;
import org.pangrova.protocol.catalog.NativeLanceBlobCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.LanceBlobDescriptor;
import org.pangrova.protocol.v2.LanceBlobPlacement;
import org.pangrova.protocol.v2.LanceBlobPlanResult;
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

    private static LanceBlobPlanResult plan(LanceBlobSelection selection, long size) {
        return LanceBlobPlanResult.newBuilder().setFieldName("image").setSdkJoined(true)
                .setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()))
                .setBlobDescriptor(LanceBlobDescriptor.newBuilder().setRelativePath("_blobs/source")
                        .setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED)
                        .setObjectOffset(11).setLength(size).setExpectedObjectBytes(size + 20)).build();
    }

    @Test
    void wholeValueUsesOnlyTheSelectedExtentAndCannotBeTruncatedOrRedirected() {
        var whole = new BlobSlice("image", 4, 29, 1);
        var admission = new OriginalInputInsertAdmission("query", "tenant",
                new QualifiedTableName("lake", "default", "frames"), new NativeOriginalInputLimits(1, 64, 64, 1),
                whole);
        var selection = LanceBlobSelection.newBuilder().setFieldName("image").setPartitionId(1)
                .setPhysicalOffset(3).setStableRowId(29).setFieldId(7)
                .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder().setTenantId("tenant").setVersion(4))
                .build();
        var plan = plan(selection, 12);
        var input = OriginalArrowRetainedMediaInput.newBuilder().setSelection(selection).setDestinationColumn("image")
                .setExecutionId("query").setRangeLength(12).setOriginalPlan(plan).build();
        assertThat(admission.withResolvedMedia(input).resolvedMedia()).contains(input);
        for (var other : java.util.List.of(input.toBuilder().setRangeLength(11), input.toBuilder().setRangeOffset(1),
                input.toBuilder().setExecutionId("other"), input.toBuilder().clearOriginalPlan(),
                input.toBuilder().setOriginalPlan(plan.toBuilder().setSdkJoined(false)),
                input.toBuilder().setOriginalPlan(plan(selection, 13)))) {
            assertThatIllegalArgumentException().isThrownBy(() -> admission.withResolvedMedia(other.build()));
        }
        long maximum = NativeLanceBlobCodec.MAX_RETAINED_INPUT_BYTES;
        assertThat(whole.resolve(selection, plan(selection, maximum)).orElseThrow().rangeLength()).isEqualTo(maximum);
        assertThat(whole.resolve(selection, plan(selection, maximum + 1))).isEmpty();
        assertThat(whole.resolve(selection, plan(selection, 0))).isEmpty();
        assertThat(whole.resolve(selection, plan.toBuilder().clearBlobDescriptor().setIsNull(true).build())).isEmpty();
        assertThat(whole.resolve(selection, plan.toBuilder().setBlobDescriptor(plan.getBlobDescriptor().toBuilder()
                .setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE)).build())).isEmpty();
        var stale = selection.toBuilder().setAcceptedSnapshot(selection.getAcceptedSnapshot().toBuilder()
                .setVersion(3)).build();
        assertThat(whole.resolve(stale, plan(stale, 12))).isEmpty();
    }

    @Test
    void inlineSliceCannotReadAdjacentBytesOrAnotherDataFile() {
        var selected = LanceBlobSelection.newBuilder().setFieldName("image").setPartitionId(1)
                .setPhysicalOffset(3).setStableRowId(29).setFieldId(7)
                .addDescriptorObjects(org.pangrova.protocol.v2.LanceReadObjectReceipt.newBuilder()
                        .setRelativePath("data/selected.lance"))
                .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder().setTenantId("tenant").setVersion(4))
                .build();
        var descriptor = plan(selected, 3).getBlobDescriptor().toBuilder().setRelativePath("data/selected.lance")
                .setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE);
        var joined = plan(selected, 3).toBuilder().setBlobDescriptor(descriptor).build();
        var whole = new BlobSlice("image", 4, 29, 1);
        assertThat(whole.resolve(selected, joined).orElseThrow().rangeLength()).isEqualTo(3);
        assertThat(new BlobSlice("image", 4, 29, 1, 2, 1).resolve(selected, joined))
                .contains(new RetainedMediaCell("image", 1, 3, 29, 7, 1, 2));
        assertThat(new BlobSlice("image", 4, 29, 2, 2, 1).resolve(selected, joined)).isEmpty();
        assertThat(whole.resolve(selected, joined.toBuilder().setBlobDescriptor(
                descriptor.setRelativePath("data/other.lance")).build())).isEmpty();
    }

    @Test
    void externalModeCannotBeSubstitutedAfterAdmission() {
        var target = new QualifiedTableName("lake", "default", "frames");
        var limits = new NativeOriginalInputLimits(1, 64, 64, 1);
        var reference = new BlobSlice("image", 4, 29, 2, java.util.OptionalLong.of(8), 1, true);
        var admission = new OriginalInputInsertAdmission("query", "tenant", target, limits, reference);
        var copy = new OriginalInputInsertAdmission("query", "tenant", target, limits,
                new BlobSlice("image", 4, 29, 2, 8, 1));
        var snapshot = AcceptedSourceSnapshotRef.newBuilder().setTenantId("tenant").setVersion(4)
                .setDatasetUri("s3://bucket/frames").build();
        var selection = LanceBlobSelection.newBuilder().setFieldName("image").setPartitionId(1)
                .setPhysicalOffset(3).setStableRowId(29).setFieldId(7).setAcceptedSnapshot(snapshot).build();
        var input = OriginalArrowRetainedMediaInput.newBuilder().setSelection(selection).setDestinationColumn("image")
                .setExecutionId("query").setRangeOffset(2).setRangeLength(8)
                .setOriginalPlan(plan(selection, 10)).setExternalReference(true).build();
        assertThat(admission.withResolvedMedia(input).resolvedMedia()).contains(input);
        assertThatIllegalArgumentException().isThrownBy(() -> copy.withResolvedMedia(input));
        assertThatIllegalArgumentException().isThrownBy(() ->
                admission.withResolvedMedia(input.toBuilder().clearExternalReference().build()));
        var other = selection.toBuilder().setAcceptedSnapshot(snapshot.toBuilder()
                .setDatasetUri("oss://bucket/frames")).build();
        assertThat(reference.resolve(other, plan(other, 10))).isEmpty();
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
                .setExecutionId("query").setRangeOffset(2).setRangeLength(8)
                .setOriginalPlan(plan(selection, 10)).build();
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
