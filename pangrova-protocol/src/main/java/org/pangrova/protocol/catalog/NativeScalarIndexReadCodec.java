package org.pangrova.protocol.catalog;

import io.substrait.proto.Expression;
import io.substrait.proto.Plan;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.SelectedMembers;
import org.pangrova.protocol.function.declaration.FunctionBindingDeclarations;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.FunctionKind;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceScalarIndexReadPlanRequest;
import org.pangrova.protocol.v2.LanceScalarIndexReadPlanResult;
import org.pangrova.protocol.v2.LanceScalarIndexReadSelection;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Private original scalar-index read wire; does not enable any query or deployment capability. */
@Internal
public final class NativeScalarIndexReadCodec {
    public static final long MAX_ROWS = 4096;
    // The original SDK cap includes the separately transferred manifest owner.
    public static final int MAX_SELECTED_OBJECTS = SourceExactClosureAuthority.MAX_SELECTED_MEMBERS - 1;
    private static final int MAX_UPPER_RELATIONS = 32;
    private static final int MAX_FIELD_NAME_LENGTH = 8192;
    // The ordinary Calcite compiler declares the canonical base equality
    // name; the independently typed operands below establish the i64 signature.
    private static final String EQUAL = "equal:";
    private static final String TYPED_EQUAL = "equal:i64_i64";
    private static final String COMPARISON = FunctionBindingDeclarations.canonicalUrn(
            FunctionKind.FUNCTION_KIND_SCALAR, "comparison", "equal");

    private NativeScalarIndexReadCodec() {}

    /** Only the original durable accepted authority supplies the manifest receipt and complete seal. */
    public static LanceScalarIndexReadPlanRequest plan(AcceptedSourceSnapshot snapshot,
            CatalogExecutionBinding catalog, int fieldId, List<String> projection,
            NativeDatasetReadReceiptPort.ReadPlanningLimits limits, SourceExactClosureAuthority authority) {
        limits.requireCurrent();
        var original = authority.selectAcceptedExactMembers(snapshot, List.of());
        var request = LanceScalarIndexReadPlanRequest.newBuilder()
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(snapshot, catalog)).setFieldId(fieldId)
                .addAllPhysicalProjection(projection).setDeadlineEpochMs(limits.deadlineEpochMs())
                .setMetadataBudgetBytes(limits.metadataBytes()).setManifestOnly(receipts(snapshot, original, List.of()))
                .build();
        requirePlan(request, catalog);
        limits.requireCurrent();
        return request;
    }

    /** Validate the original bounded manifest-only planning request and recover its accepted source. */
    public static AcceptedSourceSnapshot requirePlan(LanceScalarIndexReadPlanRequest request,
            CatalogExecutionBinding catalog) {
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasAcceptedSnapshot()
                || !request.hasManifestOnly() || !request.hasFieldId() || request.getFieldId() < 0
                || request.getDeadlineEpochMs() <= 0 || request.getMetadataBudgetBytes() <= 0
                || request.getMetadataBudgetBytes() > NativeDatasetReadPlanCodec.MAX_METADATA_BYTES
                || request.getManifestOnly().getObjectsCount() != 0
                || request.getManifestOnly().getPhysicalProjectionCount() != 0) {
            throw invalid("Scalar metadata planning requires its original manifest-only selection");
        }
        var source = source(request.getAcceptedSnapshot(), catalog);
        if (source.manifestSize() > request.getMetadataBudgetBytes()) {
            throw invalid("Scalar manifest exceeds its original metadata reservation");
        }
        NativeDatasetReadPlanCodec.requireProjection(request.getPhysicalProjectionList());
        NativeDatasetReadReceiptCodec.decodeSelection(request.getManifestOnly(), source, Optional.empty());
        return source;
    }

    /** The Native plan derives field name, UUID, physical population and requirements from its real manifest. */
    public static List<Required> requireResult(LanceScalarIndexReadPlanRequest original,
            LanceScalarIndexReadPlanResult result) {
        var source = requirePlan(original, original.getAcceptedSnapshot().getCatalog());
        requireResultIdentity(original, result);
        return requiredObjects(result, source);
    }

    private static void requireResultIdentity(LanceScalarIndexReadPlanRequest original,
            LanceScalarIndexReadPlanResult result) {
        if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined()
                || !result.getAcceptedSnapshot().equals(original.getAcceptedSnapshot())
                || !result.hasFieldId() || result.getFieldId() != original.getFieldId()
                || result.getSegmentUuid().size() != 16 || result.getPhysicalRows() <= 0
                || result.getPhysicalRows() > MAX_ROWS || result.getObjectsCount() <= 0
                || result.getObjectsCount() > MAX_SELECTED_OBJECTS
                || !result.getPhysicalProjectionList().equals(original.getPhysicalProjectionList())
                || !validField(result.getFieldName())
                || !result.getPhysicalProjectionList().contains(result.getFieldName())) {
            throw invalid("Scalar SDK plan differs from its original bounded field/projection");
        }
    }

    private static List<Required> requiredObjects(LanceScalarIndexReadPlanResult result,
            AcceptedSourceSnapshot source) {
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
                throw invalid("Scalar SDK dependencies differ from their bounded original declaration");
            }
            required.add(new Required(source.datasetUri() + "/" + path,
                    object.hasExpectedSizeBytes() ? object.getExpectedSizeBytes() : -1));
            previous = path;
        }
        return List.copyOf(required);
    }

    /** Hydrate precisely the real Native plan with original accepted object revisions; no new provider observation. */
    public static LanceScalarIndexReadSelection bind(LanceScalarIndexReadPlanRequest original,
            LanceScalarIndexReadPlanResult plan, long equality, SourceExactClosureAuthority authority) {
        var catalog = original.getAcceptedSnapshot().getCatalog();
        var source = requirePlan(original, catalog);
        var required = requireResult(original, plan);
        var selected = authority.selectAcceptedExactMembers(source, required);
        var wire = receipts(source, selected, required);
        var before = original.getManifestOnly();
        if (!before.getManifest().equals(wire.getManifest())
                || before.getCompleteDataObjects() != wire.getCompleteDataObjects()
                || !before.getCompleteMembershipSha256().equals(wire.getCompleteMembershipSha256())) {
            throw invalid("Original accepted scalar member seal changed during planning");
        }
        var selection = LanceScalarIndexReadSelection.newBuilder().setAcceptedSnapshot(original.getAcceptedSnapshot())
                .setFieldId(plan.getFieldId()).setFieldName(plan.getFieldName()).setSegmentUuid(plan.getSegmentUuid())
                .setEqualsI64(equality).setPhysicalRows(plan.getPhysicalRows())
                .setExactReadReceipts(wire.toBuilder().addAllPhysicalProjection(plan.getPhysicalProjectionList()))
                .build();
        requireSelection(selection, catalog);
        return selection;
    }

    /** Decode wire consistency only. This is not a Worker/deployment qualification or authority to grant reads. */
    public static NativeDatasetReadReceiptCodec.SelectedReadReceipts requireSelection(
            LanceScalarIndexReadSelection selection, CatalogExecutionBinding catalog) {
        if (!selection.getUnknownFields().asMap().isEmpty() || !selection.hasAcceptedSnapshot()
                || !selection.hasExactReadReceipts() || !selection.hasFieldId() || selection.getFieldId() < 0
                || !validField(selection.getFieldName()) || !selection.hasEqualsI64()
                || selection.getSegmentUuid().size() != 16 || selection.getPhysicalRows() <= 0
                || selection.getPhysicalRows() > MAX_ROWS || selection.getExactReadReceipts().getObjectsCount() <= 0
                || selection.getExactReadReceipts().getObjectsCount() > MAX_SELECTED_OBJECTS
                || !selection.getExactReadReceipts().getPhysicalProjectionList().contains(selection.getFieldName())) {
            throw invalid("Scalar read requires its original exact field and complete selected receipt cohort");
        }
        NativeDatasetReadPlanCodec.requireProjection(selection.getExactReadReceipts().getPhysicalProjectionList());
        return NativeDatasetReadReceiptCodec.decodeSelection(selection.getExactReadReceipts(),
                source(selection.getAcceptedSnapshot(), catalog), Optional.empty());
    }

    /** Original bound predicate and projection, with no storage or Worker authorization. */
    public record OriginalEquality(String fieldName, List<String> projection, long value) {
        public OriginalEquality {
            projection = List.copyOf(projection);
        }
    }

    /** Detect only the precisely supported plan before requesting any optional storage selection. */
    public static Optional<OriginalEquality> inspectOriginalPredicate(Plan original, String sourceId) {
        try {
            return Optional.of(originalEquality(original, sourceId));
        } catch (IllegalArgumentException unsupported) {
            return Optional.empty();
        }
    }

    /** The same original protected equality and scan projection remain in the actual Velox plan. */
    public static void requireOriginalPredicate(Plan original, String sourceId,
            LanceScalarIndexReadSelection selection) {
        var equality = originalEquality(original, sourceId);
        if (!sourceId.startsWith(selection.getAcceptedSnapshot().getCatalog().getCatalogName() + ".")
                || !equality.fieldName().equals(selection.getFieldName())
                || !equality.projection().equals(selection.getExactReadReceipts().getPhysicalProjectionList())
                || equality.value() != selection.getEqualsI64()) {
            throw invalid("Scalar lookup does not match the original typed predicate");
        }
    }

    private static OriginalEquality originalEquality(Plan original, String sourceId) {
        SubstraitProtocolVersion.validate(original);
        if (original.getRelationsCount() != 1 || !original.getRelations(0).hasRoot()) {
            throw invalid("Scalar read requires one original ordinary query root");
        }
        var relation = original.getRelations(0).getRoot().getInput();
        int visited = 0;
        // Operators above the exact filter remain unchanged. Nothing may intervene
        // between the original positive equality and its named physical ReadRel.
        while (!relation.hasFilter() && ++visited <= MAX_UPPER_RELATIONS) {
            relation = switch (relation.getRelTypeCase()) {
                case PROJECT -> relation.getProject().getInput();
                case FETCH -> relation.getFetch().getInput();
                case SORT -> relation.getSort().getInput();
                case AGGREGATE -> relation.getAggregate().getInput();
                default -> throw invalid("Scalar read requires its original direct positive equality");
            };
        }
        if (!relation.hasFilter() || !relation.getFilter().getInput().hasRead()) {
            throw invalid("Scalar equality must directly govern its one original read occurrence");
        }
        var read = relation.getFilter().getInput().getRead();
        var fields = originalFields(read, sourceId);
        var function = requireEquality(original, relation.getFilter().getCondition());
        var left = function.getArguments(0).getValue();
        var right = function.getArguments(1).getValue();
        for (int ordinal = 0; ordinal < fields.size(); ordinal++) {
            var field = SubstraitRelationLayout.rootFieldReference(ordinal);
            var literal = field.equals(left) ? right : field.equals(right) ? left : null;
            if (literal != null && literal.hasLiteral() && literal.getLiteral().hasI64()
                    && literal.equals(Expression.newBuilder().setLiteral(
                            Expression.Literal.newBuilder().setI64(literal.getLiteral().getI64())).build())) {
                return new OriginalEquality(fields.get(ordinal), fields, literal.getLiteral().getI64());
            }
        }
        throw invalid("Scalar filter does not match one original field and typed i64 literal");
    }

    private static List<String> originalFields(io.substrait.proto.ReadRel read, String sourceId) {
        var names = read.getNamedTable().getNamesList();
        if (!read.hasNamedTable() || names.size() != 3 || !String.join(".", names).equals(sourceId)
                || !read.hasBaseSchema() || read.getCommon().hasEmit() || read.hasProjection()
                || read.hasFilter() || read.hasBestEffortFilter()) {
            throw invalid("Scalar predicate differs from its original unmodified named physical source");
        }
        var fields = SubstraitRelationLayout.topLevelNames(read.getBaseSchema());
        NativeDatasetReadPlanCodec.requireProjection(fields);
        if (read.getBaseSchema().getStruct().getTypesCount() != fields.size()
                || read.getBaseSchema().getStruct().getTypesList().stream().anyMatch(type -> !type.hasI64())) {
            throw invalid("Scalar read differs from its original fixed-width base schema");
        }
        return fields;
    }

    private static Expression.ScalarFunction requireEquality(Plan plan, Expression condition) {
        if (!condition.hasScalarFunction()) throw invalid("Scalar filter requires one typed equality");
        var function = condition.getScalarFunction();
        var declarations = plan.getExtensionsList().stream().filter(entry -> entry.hasExtensionFunction()
                && entry.getExtensionFunction().getFunctionAnchor() == function.getFunctionReference()).toList();
        if (declarations.size() != 1 || !isCanonicalEquality(declarations.get(0).getExtensionFunction().getName())
                || function.getArgumentsCount() != 2 || !function.getOutputType().hasBool()
                || function.getArgumentsList().stream().anyMatch(arg -> !arg.hasValue())) {
            throw invalid("Scalar filter is not the original canonical i64 equality");
        }
        int urn = declarations.get(0).getExtensionFunction().getExtensionUrnReference();
        var namespaces = plan.getExtensionUrnsList().stream()
                .filter(entry -> entry.getExtensionUrnAnchor() == urn).toList();
        if (namespaces.size() != 1 || !COMPARISON.equals(namespaces.get(0).getUrn())) {
            throw invalid("Scalar filter is not the original core comparison function");
        }
        return function;
    }

    private static boolean isCanonicalEquality(String name) {
        return EQUAL.equals(name) || TYPED_EQUAL.equals(name);
    }

    /** Private whole-snapshot split identity includes the full typed selection, not a fabricated partition ID. */
    public static String dataObjectId(LanceScalarIndexReadSelection selection) {
        var source = selection.getAcceptedSnapshot();
        return source.getTableId() + ":" + source.getVersion() + ":scalar:"
                + Sha256Digests.sha256Hex(selection.toByteArray());
    }

    /** Construct the original private split after matching its actual typed query predicate. */
    public static DataSplit split(String sourceId, LanceScalarIndexReadSelection selection, Plan original) {
        var accepted = selection.getAcceptedSnapshot();
        requireSelection(selection, accepted.getCatalog());
        requireOriginalPredicate(original, sourceId, selection);
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("lance", sourceId,
                Long.toString(accepted.getVersion()), dataObjectId(selection), accepted.getDatasetUri(), 0, 0, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                        .setLanceScalarIndex(selection).build())).toBuilder().setCatalog(accepted.getCatalog()).build();
    }

    private static AcceptedSourceSnapshot source(org.pangrova.protocol.v2.AcceptedSourceSnapshotRef wire,
            CatalogExecutionBinding catalog) {
        var source = SourceSnapshotCodec.decode(wire, catalog);
        if (!source.datasetUri().startsWith("s3://") || source.exactRevisionScopeSha256().isEmpty()
                || !SourceSnapshotCodec.encode(source, catalog).equals(wire)) {
            throw invalid("Scalar read requires its original root-local retained S3 cohort");
        }
        return source;
    }

    private static LancePartitionReadReceipts receipts(AcceptedSourceSnapshot source,
            SelectedMembers selected, List<Required> required) {
        Objects.requireNonNull(selected);
        var closure = selected.closure();
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        var actual = CatalogObjectMembership.verifyExact(scope, required.iterator(), selected.receipts().iterator());
        if (!closure.publication().equals(SourceRetentionIdentity.from(source))
                || !Sha256Digests.equalSha256(actual.digest(scope), selected.selectedMembershipSha256())) {
            throw invalid("Scalar receipt selection differs from the original accepted authority");
        }
        var wire = LancePartitionReadReceipts.newBuilder()
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(source.datasetUri(), closure.manifest()))
                .setSelectedMembershipSha256(
                        NativeDatasetReadReceiptCodec.checksum(selected.selectedMembershipSha256()))
                .setCompleteDataObjects(closure.dataObjects())
                .setCompleteMembershipSha256(NativeDatasetReadReceiptCodec.checksum(closure.dataMembershipSha256()));
        selected.receipts().forEach(receipt -> wire.addObjects(
                NativeDatasetReadReceiptCodec.encodeObject(source.datasetUri(), receipt)));
        var result = wire.build();
        NativeDatasetReadReceiptCodec.decodeSelection(result, source, Optional.of(required));
        return result;
    }

    private static boolean validField(String name) {
        return !name.isEmpty() && name.length() <= MAX_FIELD_NAME_LENGTH && name.chars().allMatch(ch -> ch == '_'
                || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9');
    }

    private static IllegalArgumentException invalid(String message) { return new IllegalArgumentException(message); }
}
