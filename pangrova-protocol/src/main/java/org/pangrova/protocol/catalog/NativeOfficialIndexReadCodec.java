package org.pangrova.protocol.catalog;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Plan;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Type;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LanceOfficialIndexQuery;
import org.pangrova.protocol.v2.LanceOfficialIndexReadIntent;
import org.pangrova.protocol.v2.LanceOfficialIndexReadPlanRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexReadPlanResult;
import org.pangrova.protocol.v2.LanceOfficialIndexReadSelection;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.protocol.type.VectorLogicalType;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Private original ranked-read semantic contract; ordinary scans cannot substitute for this operation. */
@Internal
public final class NativeOfficialIndexReadCodec {
    public static final long MAX_ROWS = NativeDatasetReadReceiptPort.MAX_INITIAL_INDEX_ROWS;
    public static final int MAX_SELECTED_OBJECTS = SourceExactClosureAuthority.MAX_SELECTED_MEMBERS - 1;
    private static final int MAX_FIELD_NAME_LENGTH = 8192;

    private NativeOfficialIndexReadCodec() {}

    /** Locate this exact semantic declaration before deciding whether ordinary fallback is legal. */
    public static boolean declares(Plan original) {
        var pending = new java.util.ArrayDeque<com.google.protobuf.Message>();
        pending.add(original);
        while (!pending.isEmpty()) {
            var message = pending.removeFirst();
            if (message instanceof Any any && any.is(LanceOfficialIndexReadIntent.class)) return true;
            for (var value : message.getAllFields().values()) {
                if (value instanceof com.google.protobuf.Message nested) pending.add(nested);
                else if (value instanceof List<?> list) {
                    for (var element : list) {
                        if (element instanceof com.google.protobuf.Message nested) pending.add(nested);
                    }
                }
            }
        }
        return false;
    }

    /** Exactly one explicitly selected semantic ReadRel, not an optimization hint. */
    public static LanceOfficialIndexReadIntent inspect(Plan original) {
        SubstraitProtocolVersion.validate(original);
        if (original.getRelationsCount() != 1 || !original.getRelations(0).hasRoot()
                || !original.getRelations(0).getRoot().getInput().hasRead()) {
            throw invalid("Official ranked read requires one direct original query root");
        }
        var read = original.getRelations(0).getRoot().getInput().getRead();
        if (!read.hasAdvancedExtension() || !read.getAdvancedExtension().hasEnhancement()
                || read.getAdvancedExtension().getOptimizationCount() != 0) {
            throw invalid("Original official semantic enhancement is required");
        }
        var enhancement = read.getAdvancedExtension().getEnhancement();
        try {
            var intent = enhancement.unpack(LanceOfficialIndexReadIntent.class);
            if (!enhancement.equals(Any.pack(intent))) {
                throw invalid("Original official semantic intent is not canonical");
            }
            requireIntent(intent);
            requireRead(read, intent);
            return intent;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original official semantic read", malformed);
        }
    }

    /**
     * Preserve the original ranked VECTOR declaration in the existing result-column metadata.
     * The dimension belongs to the admitted semantic search, never an arbitrary physical LIST.
     */
    public static List<ResultColumnLogicalType> resultColumnTypes(
            Plan original, List<ResultColumnLogicalType> supplied) {
        var intent = inspect(original);
        List<ResultColumnLogicalType> expected = intent.getSpec().hasVector()
                ? List.of(vectorResultColumn(original, intent)) : List.of();
        if (!supplied.isEmpty() && !supplied.equals(expected)) {
            throw invalid("Official ranked result columns differ from their original typed projection");
        }
        return expected;
    }

    private static ResultColumnLogicalType vectorResultColumn(Plan original, LanceOfficialIndexReadIntent intent) {
        int ordinal = intent.getPhysicalProjectionList().indexOf(intent.getFieldName());
        var field = original.getRelations(0).getRoot().getInput().getRead().getBaseSchema().getStruct()
                .getTypes(ordinal);
        var list = field.getList();
        var logical = VectorLogicalType.create(intent.getSpec().getVector().getDimensions(), VectorLogicalType.FLOAT32,
                nullable(list.getNullability()), nullable(list.getType().getFp32().getNullability()));
        if (!logical.getSubstraitType().equals(field)) {
            throw invalid("Official ranked VECTOR result differs from its canonical declared list");
        }
        return ResultColumnLogicalType.newBuilder().setColumnIndex(ordinal).setLogicalType(logical).build();
    }

    private static boolean nullable(Type.Nullability value) {
        return switch (value) {
            case NULLABILITY_NULLABLE -> true;
            case NULLABILITY_REQUIRED -> false;
            default -> throw invalid("Official ranked VECTOR result requires explicit nullability");
        };
    }

    private static void requireIntent(LanceOfficialIndexReadIntent intent) {
        if (!intent.getUnknownFields().asMap().isEmpty() || !intent.hasFieldId() || intent.getFieldId() < 0
                || !validField(intent.getFieldName()) || intent.getSourceId().isBlank()
                || !intent.hasSpec() || !intent.hasQuery()
                || !intent.getPhysicalProjectionList().contains(intent.getFieldName())) {
            throw invalid("Original ranked read lacks its exact declared source, field and query");
        }
        requireQuery(intent.getSpec(), intent.getQuery(), MAX_ROWS);
        requireProjection(intent.getPhysicalProjectionList());
    }

    public static String scoreColumn(LanceOfficialIndexSpec spec) {
        LanceOfficialIndexProposal.requireSpec(spec);
        return spec.hasVector() ? "_distance" : "_score";
    }

    private static void requireProjection(List<String> physical) {
        NativeDatasetReadPlanCodec.requireProjection(physical);
        if (physical.contains("_rowaddr") || physical.contains("_rowid")
                || physical.contains("_distance") || physical.contains("_score")) {
            throw invalid("Original ranked projection may not contain internal SDK fields");
        }
    }

    private static void requireRead(ReadRel read, LanceOfficialIndexReadIntent intent) {
        var names = read.getNamedTable().getNamesList();
        if (!read.hasNamedTable() || names.size() != 3 || !String.join(".", names).equals(intent.getSourceId())
                || read.getNamedTable().hasAdvancedExtension() || !read.hasBaseSchema()
                || read.getCommon().hasEmit() || read.hasFilter() || read.hasBestEffortFilter()
                || read.hasProjection()) {
            throw invalid("Official ranked query differs from its original named retained source");
        }
        var expected = new ArrayList<>(intent.getPhysicalProjectionList());
        expected.add(scoreColumn(intent.getSpec()));
        var namesInSchema = SubstraitRelationLayout.topLevelNames(read.getBaseSchema());
        var types = read.getBaseSchema().getStruct().getTypesList();
        if (!expected.equals(namesInSchema) || types.size() != expected.size()
                || !types.get(types.size() - 1).hasFp32()
                || types.get(types.size() - 1).getFp32().getNullability() != Type.Nullability.NULLABILITY_REQUIRED) {
            throw invalid("Official ranked read must declare original fields followed by its F32 score");
        }
        int searched = intent.getPhysicalProjectionList().indexOf(intent.getFieldName());
        var field = types.get(searched);
        if (intent.getSpec().hasVector() ? !field.hasList() || !field.getList().getType().hasFp32()
                : !field.hasString()) {
            throw invalid("Original searched field differs from its typed official SDK profile");
        }
        for (int i = 0; i < types.size() - 1; i++) {
            if (i == searched) continue;
            var type = types.get(i);
            if (!type.hasI64() && !type.hasFp32() && !type.hasFp64() && !type.hasBool()) {
                throw invalid("First ranked read supports only its actual searched field and bounded ordinary values");
            }
        }
    }

    private static void requireQuery(LanceOfficialIndexSpec spec, LanceOfficialIndexQuery query, long rows) {
        LanceOfficialIndexProposal.requireSpec(spec);
        if (!query.getUnknownFields().asMap().isEmpty() || rows <= 0 || rows > MAX_ROWS) {
            throw invalid("Invalid original typed official query");
        }
        if (spec.hasVector() && query.hasVector()) {
            var vector = query.getVector();
            if (!vector.getUnknownFields().asMap().isEmpty()
                    || vector.getValuesCount() != spec.getVector().getDimensions()
                    || vector.getValuesList().stream().anyMatch(value -> !Float.isFinite(value))
                    || vector.getK() <= 0 || vector.getK() > rows) {
                throw invalid("Original vector query requires exact finite F32 dimensions and bounded top-k");
            }
        } else if (spec.hasText() && query.hasText()) {
            var text = query.getText();
            if (!text.getUnknownFields().asMap().isEmpty() || text.getText().isBlank()
                    || text.getText().getBytes(StandardCharsets.UTF_8).length > MAX_FIELD_NAME_LENGTH
                    || text.getLimit() <= 0 || text.getLimit() > rows) {
                throw invalid("Original full-text query requires a bounded literal BM25 Match");
            }
        } else {
            throw invalid("Official query differs from its original typed index kind");
        }
    }

    /** Only an original retained owner may call this metadata-only plan with its actual accepted manifest. */
    public static LanceOfficialIndexReadPlanRequest plan(AcceptedSourceSnapshot snapshot,
            CatalogExecutionBinding catalog, LanceOfficialIndexReadIntent intent,
            NativeDatasetReadReceiptPort.ReadPlanningLimits limits, SourceExactClosureAuthority authority) {
        requireIntent(intent);
        limits.requireCurrent();
        var selected = authority.selectAcceptedExactMembers(snapshot, List.of());
        var result = LanceOfficialIndexReadPlanRequest.newBuilder()
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(snapshot, catalog)).setFieldId(intent.getFieldId())
                .addAllPhysicalProjection(intent.getPhysicalProjectionList()).setSpec(intent.getSpec())
                .setDeadlineEpochMs(limits.deadlineEpochMs())
                .setMetadataBudgetBytes(Math.min(limits.metadataBytes(),
                        NativeDatasetReadReceiptPort.MAX_INDEX_METADATA_BYTES))
                .setManifestOnly(NativeDatasetReadReceiptCodec.encodeSelected(snapshot, selected, List.of())).build();
        requirePlan(result, catalog);
        limits.requireCurrent();
        return result;
    }

    /** Verify the exact bounded manifest-only request, not its authority. */
    public static AcceptedSourceSnapshot requirePlan(LanceOfficialIndexReadPlanRequest request,
            CatalogExecutionBinding catalog) {
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasAcceptedSnapshot()
                || !request.hasManifestOnly() || !request.hasFieldId() || request.getFieldId() < 0
                || !request.hasSpec() || request.getDeadlineEpochMs() <= 0 || request.getMetadataBudgetBytes() <= 0
                || request.getMetadataBudgetBytes() > NativeDatasetReadReceiptPort.MAX_INDEX_METADATA_BYTES
                || request.getManifestOnly().getObjectsCount() != 0
                || request.getManifestOnly().getPhysicalProjectionCount() != 0) {
            throw invalid("Official metadata planning requires its original manifest-only exact selection");
        }
        LanceOfficialIndexProposal.requireSpec(request.getSpec());
        var source = source(request.getAcceptedSnapshot(), catalog);
        if (source.manifestSize() > request.getMetadataBudgetBytes()) {
            throw invalid("Official manifest exceeds its original metadata reservation");
        }
        requireProjection(request.getPhysicalProjectionList());
        NativeDatasetReadReceiptCodec.decodeSelection(request.getManifestOnly(), source, Optional.empty());
        return source;
    }

    /** Real Native result derives the selected official segment, stable ID details and exact physical requirements. */
    public static List<Required> requireResult(LanceOfficialIndexReadPlanRequest original,
            LanceOfficialIndexReadPlanResult result) {
        var source = requirePlan(original, original.getAcceptedSnapshot().getCatalog());
        if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined()
                || !result.getAcceptedSnapshot().equals(original.getAcceptedSnapshot())
                || !result.hasFieldId() || result.getFieldId() != original.getFieldId()
                || result.getSegmentUuid().size() != 16 || result.getIndexDetailsSha256().size() != 32
                || !result.hasSpec() || !result.getSpec().equals(original.getSpec())
                || result.getPhysicalRows() <= 0 || result.getPhysicalRows() > MAX_ROWS
                || result.getObjectsCount() <= 0 || result.getObjectsCount() > MAX_SELECTED_OBJECTS
                || !result.getPhysicalProjectionList().equals(original.getPhysicalProjectionList())
                || !validField(result.getFieldName())
                || !result.getPhysicalProjectionList().contains(result.getFieldName())) {
            throw invalid("Official SDK plan differs from its original bounded field/projection");
        }
        var required = new ArrayList<Required>(result.getObjectsCount());
        String previous = null;
        int pathBytes = 0;
        for (var object : result.getObjectsList()) {
            String path = object.getRelativePath();
            AcceptedSourceSnapshot.requireRelativePath(path);
            pathBytes = Math.addExact(pathBytes, path.length());
            if (!object.getUnknownFields().asMap().isEmpty() || path.equals(source.manifestRelativePath())
                    || (previous != null && previous.compareTo(path) >= 0)
                    || pathBytes > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES
                    || (object.hasExpectedSizeBytes() && object.getExpectedSizeBytes() < 0)) {
                throw invalid("Official SDK dependencies differ from their bounded original declaration");
            }
            required.add(new Required(source.datasetUri() + "/" + path,
                    object.hasExpectedSizeBytes() ? object.getExpectedSizeBytes() : -1));
            previous = path;
        }
        return List.copyOf(required);
    }

    /** Hydrate the real SDK requirements from the original catalog membership, never latest object versions. */
    public static LanceOfficialIndexReadSelection bind(LanceOfficialIndexReadPlanRequest original,
            LanceOfficialIndexReadPlanResult plan, LanceOfficialIndexReadIntent intent,
            SourceExactClosureAuthority authority) {
        var source = requirePlan(original, original.getAcceptedSnapshot().getCatalog());
        var required = requireResult(original, plan);
        requireIntent(intent);
        requireQuery(intent.getSpec(), intent.getQuery(), plan.getPhysicalRows());
        if (intent.getFieldId() != plan.getFieldId() || !intent.getFieldName().equals(plan.getFieldName())
                || !intent.getSpec().equals(plan.getSpec())
                || !intent.getPhysicalProjectionList().equals(plan.getPhysicalProjectionList())) {
            throw invalid("Actual official index field/profile differs from original semantic query");
        }
        var wire = NativeDatasetReadReceiptCodec.encodeSelected(source,
                authority.selectAcceptedExactMembers(source, required), required);
        var before = original.getManifestOnly();
        if (!before.getManifest().equals(wire.getManifest())
                || before.getCompleteDataObjects() != wire.getCompleteDataObjects()
                || !before.getCompleteMembershipSha256().equals(wire.getCompleteMembershipSha256())) {
            throw invalid("Original accepted official member seal changed during planning");
        }
        var selection = LanceOfficialIndexReadSelection.newBuilder()
                .setAcceptedSnapshot(original.getAcceptedSnapshot()).setFieldId(plan.getFieldId())
                .setFieldName(plan.getFieldName()).setSegmentUuid(plan.getSegmentUuid())
                .setSpec(plan.getSpec()).setIndexDetailsSha256(plan.getIndexDetailsSha256())
                .setQuery(intent.getQuery()).setPhysicalRows(plan.getPhysicalRows())
                .setExactReadReceipts(wire.toBuilder().addAllPhysicalProjection(plan.getPhysicalProjectionList()))
                .build();
        requireSelection(selection, original.getAcceptedSnapshot().getCatalog());
        return selection;
    }

    /** Verify selected immutable receipt consistency; qualification remains independent. */
    public static NativeDatasetReadReceiptCodec.SelectedReadReceipts requireSelection(
            LanceOfficialIndexReadSelection selection, CatalogExecutionBinding catalog) {
        if (!selection.getUnknownFields().asMap().isEmpty() || !selection.hasAcceptedSnapshot()
                || !selection.hasExactReadReceipts() || !selection.hasFieldId() || selection.getFieldId() < 0
                || !selection.hasSpec() || !selection.hasQuery() || !validField(selection.getFieldName())
                || selection.getSegmentUuid().size() != 16 || selection.getIndexDetailsSha256().size() != 32
                || selection.getPhysicalRows() <= 0 || selection.getPhysicalRows() > MAX_ROWS
                || selection.getExactReadReceipts().getObjectsCount() <= 0
                || selection.getExactReadReceipts().getObjectsCount() > MAX_SELECTED_OBJECTS
                || !selection.getExactReadReceipts().getPhysicalProjectionList().contains(selection.getFieldName())) {
            throw invalid("Official read requires its original exact field and selected stable segment");
        }
        requireQuery(selection.getSpec(), selection.getQuery(), selection.getPhysicalRows());
        requireProjection(selection.getExactReadReceipts().getPhysicalProjectionList());
        return NativeDatasetReadReceiptCodec.decodeSelection(selection.getExactReadReceipts(),
                source(selection.getAcceptedSnapshot(), catalog), Optional.empty());
    }

    public static LanceOfficialIndexReadIntent intent(String sourceId, LanceOfficialIndexReadSelection selected) {
        return LanceOfficialIndexReadIntent.newBuilder().setSourceId(sourceId).setFieldId(selected.getFieldId())
                .setFieldName(selected.getFieldName()).setSpec(selected.getSpec()).setQuery(selected.getQuery())
                .addAllPhysicalProjection(selected.getExactReadReceipts().getPhysicalProjectionList()).build();
    }

    public static String dataObjectId(LanceOfficialIndexReadSelection selection) {
        var source = selection.getAcceptedSnapshot();
        return source.getTableId() + ":" + source.getVersion() + ":official:"
                + Sha256Digests.sha256Hex(selection.toByteArray());
    }

    /** Reconstruct the exact admitted semantic split; an ordinary ReadRel cannot use this split. */
    public static DataSplit split(String sourceId, LanceOfficialIndexReadSelection selection, Plan original) {
        var accepted = selection.getAcceptedSnapshot();
        requireSelection(selection, accepted.getCatalog());
        if (!inspect(original).equals(intent(sourceId, selection))
                || !sourceId.startsWith(accepted.getCatalog().getCatalogName() + ".")) {
            throw invalid("Official rank selection differs from its original typed query");
        }
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("lance", sourceId,
                Long.toString(accepted.getVersion()), dataObjectId(selection), accepted.getDatasetUri(), 0, 0, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                        .setLanceOfficialIndex(selection).build())).toBuilder()
                .setCatalog(accepted.getCatalog()).build();
    }

    private static AcceptedSourceSnapshot source(org.pangrova.protocol.v2.AcceptedSourceSnapshotRef wire,
            CatalogExecutionBinding catalog) {
        var source = SourceSnapshotCodec.decode(wire, catalog);
        if (!source.datasetUri().startsWith("s3://") || source.exactRevisionScopeSha256().isEmpty()
                || !SourceSnapshotCodec.encode(source, catalog).equals(wire)) {
            throw invalid("Official read requires its original root-local retained S3 cohort");
        }
        return source;
    }

    private static boolean validField(String name) {
        return !name.isEmpty() && name.length() <= MAX_FIELD_NAME_LENGTH && name.chars().allMatch(ch -> ch == '_'
                || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9');
    }

    private static IllegalArgumentException invalid(String message) { return new IllegalArgumentException(message); }
}
