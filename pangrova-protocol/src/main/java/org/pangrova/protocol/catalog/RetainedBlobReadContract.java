package org.pangrova.protocol.catalog;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.RetainedBlobReadDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Optional;

/** Fixed output and frozen physical selection for a prospective Native Blob Flight producer. */
public final class RetainedBlobReadContract {
    private static final Type.Nullability REQUIRED = Type.Nullability.NULLABILITY_REQUIRED;
    private static final Type.Nullability NULLABLE = Type.Nullability.NULLABILITY_NULLABLE;
    private static final NamedStruct OUTPUT = NamedStruct.newBuilder()
            .addNames("manifest_sha256").addNames("source_manifest_sha256").addNames("size_bytes").addNames("data")
            .setStruct(Type.Struct.newBuilder().setNullability(REQUIRED)
                    .addTypes(binary(REQUIRED)).addTypes(binary(REQUIRED))
                    .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(NULLABLE)))
                    .addTypes(binary(NULLABLE)))
            .build();

    private RetainedBlobReadContract() {}

    public static NamedStruct outputSchema() {
        return OUTPUT.toBuilder().build();
    }

    /** Shape validation alone cannot grant storage, result, or deployment authority. */
    public static AcceptedSourceSnapshot requireSelection(RetainedBlobReadDetail read) {
        if (!read.getUnknownFields().asMap().isEmpty() || read.getDatasetManifestSha256().size() != 32
                || read.getPlanNodeId().isBlank() || read.getPlanNodeId().length() > 128
                || !OUTPUT.equals(read.getOutputSchema()) || !read.hasSelection() || !read.hasOriginalPlan()) {
            throw new IllegalArgumentException("Retained Blob result requires exact manifests and its fixed output");
        }
        var selection = read.getSelection();
        var catalog = selection.getAcceptedSnapshot().getCatalog();
        boolean extent = selection.getClosureProfile()
                == LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK;
        var snapshot = extent ? NativeLanceBlobCodec.requireExtentSelection(selection, catalog,
                selection.getAcceptedSnapshot().getDatasetUri().startsWith("oss://"))
                : NativeLanceBlobCodec.requireSelection(selection, catalog);
        if (extent ? read.getExtentRoleSha256().size() != 32
                || !read.getExtentRoleSha256().equals(selection.getExtentRoleSha256())
                : !read.getExtentRoleSha256().isEmpty() || read.hasPayloadMemberProof()) {
            throw new IllegalArgumentException("Retained Blob result differs from its original typed release");
        }
        requireWindow(read, snapshot, extent);
        return snapshot;
    }

    private static void requireWindow(RetainedBlobReadDetail read, AcceptedSourceSnapshot snapshot, boolean extent) {
        var selection = read.getSelection();
        var original = read.getOriginalPlan();
        NativeLanceBlobCodec.requirePlan(selection, original);
        if (selection.getFieldName().isBlank()) {
            throw new IllegalArgumentException("Retained Blob result requires its original authorized column");
        }
        var window = new NativeDatasetReadReceiptPort.BlobWindow(selection.getFieldName(), selection.getStableRowId(),
                read.getRangeOffset(), read.getRangeLength());
        if (original.getIsNull()) {
            window.requireJoined(Optional.empty());
            if (read.hasPayload() || read.hasPayloadMemberProof()) {
                throw new IllegalArgumentException("NULL retained Blob cannot carry a payload receipt");
            }
        } else {
            var descriptor = original.getBlobDescriptor();
            boolean needsPayload = window.length() != 0 || window.offset() == descriptor.getLength();
            if (!window.fits(descriptor.getLength()) || needsPayload != read.hasPayload()
                    || (extent && needsPayload != read.hasPayloadMemberProof())) {
                throw new IllegalArgumentException("Retained Blob result requires its exact range and carrier");
            }
            if (needsPayload) {
                if (extent) {
                    NativeLanceBlobCodec.requireExtentPayload(snapshot, selection, descriptor,
                            read.getPayload(), read.getPayloadMemberProof());
                } else {
                    NativeLanceBlobCodec.requirePayload(snapshot, descriptor, read.getPayload());
                }
            }
        }
    }

    /** Freeze the one exact leaf using the canonical protocol version and field order. */
    public static Plan plan(RetainedBlobReadDetail read) {
        requireSelection(read);
        var envelope = RelationDetailEnvelope.newBuilder().setSchemaVersion(1).setRetainedBlobRead(read).build();
        var detail = Any.pack(envelope);
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build()).addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().addAllNames(OUTPUT.getNamesList()).setInput(Rel.newBuilder()
                        .setExtensionLeaf(ExtensionLeafRel.newBuilder().setDetail(detail))))).build();
    }

    /** No expressions, additional inputs, remapping, or secondary output may accompany the retained leaf. */
    public static RetainedBlobReadDetail requireDirectPlan(Plan candidate) {
        if (candidate.getRelationsCount() != 1 || !candidate.getRelations(0).hasRoot()
                || !candidate.getRelations(0).getRoot().getInput().hasExtensionLeaf()) {
            throw new IllegalArgumentException("Retained Blob read requires one direct result leaf");
        }
        var payload = candidate.getRelations(0).getRoot().getInput().getExtensionLeaf().getDetail();
        try {
            var envelope = payload.unpack(RelationDetailEnvelope.class);
            var read = envelope.getRetainedBlobRead();
            if (!envelope.hasRetainedBlobRead() || !plan(read).equals(candidate)) {
                throw new IllegalArgumentException("Retained Blob read differs from its canonical direct result");
            }
            return read;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed retained Blob result leaf", malformed);
        }
    }

    /**
     * Rebind the plan to the original network task and retained owner's observed identities.
     * This does not open a local credential, acquire a pin, or qualify a Worker.
     */
    public static RetainedBlobReadDetail requireSelectedTask(TaskRequest task, ByteString heldDatasetManifest,
            CatalogExecutionBinding heldCatalog) {
        CanonicalTaskRequests.validateForAdmission(task);
        var options = task.getExecutionOptions();
        var attempt = task.getAttempt();
        var grant = task.getResourceGrant();
        if (!task.getUnknownFields().asMap().isEmpty() || !options.getUnknownFields().asMap().isEmpty()
                || task.getTaskKind() != TaskKind.TASK_KIND_READ || !options.getDirectResultOutput()
                || options.hasWrite() || options.hasShuffle() || task.getSplitsCount() != 0
                || task.getExchangeInputsCount() != 0 || task.getOperatorBindingsCount() != 0
                || task.getInitialRuntimeFiltersCount() != 0 || task.getResultColumnTypesCount() != 0
                || task.hasCdcIngest() || !attempt.hasWorkerExecutionIdentity()
                || attempt.getStageId() != 0 || attempt.getPartitionId() != 0
                || grant.getObjectStoreWriteBytes() != 0 || grant.getShuffleSendBytes() != 0
                || grant.getShuffleReceiveBytes() != 0) {
            throw new IllegalArgumentException("Retained Blob read requires one exact, read-only Worker result task");
        }
        try {
            var read = requireDirectPlan(Plan.parseFrom(task.getSubstraitPlan()));
            var original = read.getSelection();
            if (!read.getDatasetManifestSha256().equals(heldDatasetManifest)
                    || !original.getAcceptedSnapshot().getCatalog().equals(heldCatalog)
                    || !original.getAcceptedSnapshot().getTenantId().equals(task.getSecurity().getTenantId())
                    || original.getObjectReadBudgetBytes() != grant.getObjectStoreReadBytes()
                    || grant.getNativeMemoryBytes() <= read.getRangeLength()
                    || grant.getShuffleBufferBytes() <= read.getRangeLength()) {
                throw new IllegalArgumentException("Retained Blob read differs from its original held task or budget");
            }
            return read;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed retained Blob task plan", malformed);
        }
    }

    /** Detect the exact direct result for both journal projection and Worker admission. */
    public static Optional<RetainedBlobReadDetail> directLeaf(TaskRequest task) {
        if (task.getSubstraitPlan().isEmpty() || !task.getExecutionOptions().getDirectResultOutput()
                || task.getSplitsCount() != 0 || task.getExchangeInputsCount() != 0) return Optional.empty();
        try {
            var plan = Plan.parseFrom(task.getSubstraitPlan());
            if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()
                    || !plan.getRelations(0).getRoot().getInput().hasExtensionLeaf()) return Optional.empty();
            var detail = plan.getRelations(0).getRoot().getInput().getExtensionLeaf().getDetail();
            if (!detail.is(RelationDetailEnvelope.class)
                    || !detail.unpack(RelationDetailEnvelope.class).hasRetainedBlobRead()) return Optional.empty();
            return Optional.of(requireDirectPlan(plan));
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Invalid direct Native result plan", invalid);
        }
    }

    private static Type binary(Type.Nullability nullability) {
        return Type.newBuilder().setBinary(Type.Binary.newBuilder().setNullability(nullability)).build();
    }
}
