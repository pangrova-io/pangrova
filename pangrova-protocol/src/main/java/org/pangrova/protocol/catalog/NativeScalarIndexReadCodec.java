package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.Expression;
import io.substrait.proto.Plan;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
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
import org.pangrova.protocol.v2.LanceScalarIndexReadPlanRequest;
import org.pangrova.protocol.v2.LanceScalarIndexReadPlanResult;
import org.pangrova.protocol.v2.LanceScalarIndexReadSelection;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Private original scalar-index read wire; does not enable any query or deployment capability. */
@Internal
public final class NativeScalarIndexReadCodec {
    public static final long MAX_ROWS = NativeDatasetReadReceiptPort.MAX_INITIAL_INDEX_ROWS;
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
        return plan(snapshot, catalog, fieldId, projection, limits, authority, NativeScalarIndexReadProfile.SINGLE);
    }

    /** Build the manifest-only request under the read profile chosen by the qualified host. */
    public static LanceScalarIndexReadPlanRequest plan(AcceptedSourceSnapshot snapshot,
            CatalogExecutionBinding catalog, int fieldId, List<String> projection,
            NativeDatasetReadReceiptPort.ReadPlanningLimits limits, SourceExactClosureAuthority authority,
            NativeScalarIndexReadProfile profile) {
        limits.requireCurrent();
        var original = authority.selectAcceptedExactMembers(snapshot, List.of());
        var request = LanceScalarIndexReadPlanRequest.newBuilder()
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(snapshot, catalog)).setFieldId(fieldId)
                .addAllPhysicalProjection(projection).setDeadlineEpochMs(limits.deadlineEpochMs())
                .setMetadataBudgetBytes(Math.min(limits.metadataBytes(),
                        NativeDatasetReadReceiptPort.MAX_INDEX_METADATA_BYTES))
                .setManifestOnly(NativeDatasetReadReceiptCodec.encodeSelected(snapshot, original, List.of()));
        if (profile.contributors() > 1) request.setMaxIndexContributors(profile.contributors());
        if (profile == NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL) request.setExactResidual(true);
        var result = request.build();
        requirePlan(result, catalog, profile);
        limits.requireCurrent();
        return result;
    }

    /** Validate the original bounded manifest-only planning request and recover its accepted source. */
    public static AcceptedSourceSnapshot requirePlan(LanceScalarIndexReadPlanRequest request,
            CatalogExecutionBinding catalog) {
        return requirePlan(request, catalog, NativeScalarIndexReadProfile.SINGLE);
    }

    /** Validate the bounded manifest and contributor limit under the installed read profile. */
    public static AcceptedSourceSnapshot requirePlan(LanceScalarIndexReadPlanRequest request,
            CatalogExecutionBinding catalog, NativeScalarIndexReadProfile profile) {
        requireLimit(profile, request);
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasAcceptedSnapshot()
                || !request.hasManifestOnly() || !request.hasFieldId() || request.getFieldId() < 0
                || request.getDeadlineEpochMs() <= 0 || request.getMetadataBudgetBytes() <= 0
                || request.getMetadataBudgetBytes() > NativeDatasetReadReceiptPort.MAX_INDEX_METADATA_BYTES
                || request.getManifestOnly().getObjectsCount() != 0
                || request.getManifestOnly().getPhysicalProjectionCount() != 0) {
            throw invalid("Scalar metadata planning requires its original manifest-only selection");
        }
        var source = source(request.getAcceptedSnapshot(), catalog, profile);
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
        return requireResult(original, result, NativeScalarIndexReadProfile.SINGLE);
    }

    /** Validate the immutable contributor roster and exact physical dependencies for this read profile. */
    public static List<Required> requireResult(LanceScalarIndexReadPlanRequest original,
            LanceScalarIndexReadPlanResult result, NativeScalarIndexReadProfile profile) {
        var source = requirePlan(original, original.getAcceptedSnapshot().getCatalog(), profile);
        requireResultIdentity(original, result, profile);
        return requiredObjects(result, source);
    }

    private static void requireResultIdentity(LanceScalarIndexReadPlanRequest original,
            LanceScalarIndexReadPlanResult result, NativeScalarIndexReadProfile profile) {
        if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined()
                || !result.getAcceptedSnapshot().equals(original.getAcceptedSnapshot())
                || !result.hasFieldId() || result.getFieldId() != original.getFieldId()
                || !exactRoster(profile, result.getSegmentUuid(), result.getContributorUuidsList())
                || !exactResidual(profile, result.getResidualCoverageSha256())
                || result.getPhysicalRows() <= 0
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
        return bind(original, plan, equality, authority, NativeScalarIndexReadProfile.SINGLE);
    }

    /** Bind the qualified roster and original accepted object versions without another provider observation. */
    public static LanceScalarIndexReadSelection bind(LanceScalarIndexReadPlanRequest original,
            LanceScalarIndexReadPlanResult plan, long equality, SourceExactClosureAuthority authority,
            NativeScalarIndexReadProfile profile) {
        var catalog = original.getAcceptedSnapshot().getCatalog();
        var source = requirePlan(original, catalog, profile);
        var required = requireResult(original, plan, profile);
        var selected = authority.selectAcceptedExactMembers(source, required);
        var wire = NativeDatasetReadReceiptCodec.encodeSelected(source, selected, required);
        var before = original.getManifestOnly();
        if (!before.getManifest().equals(wire.getManifest())
                || before.getCompleteDataObjects() != wire.getCompleteDataObjects()
                || !before.getCompleteMembershipSha256().equals(wire.getCompleteMembershipSha256())) {
            throw invalid("Original accepted scalar member seal changed during planning");
        }
        var selection = LanceScalarIndexReadSelection.newBuilder().setAcceptedSnapshot(original.getAcceptedSnapshot())
                .setFieldId(plan.getFieldId()).setFieldName(plan.getFieldName()).setSegmentUuid(plan.getSegmentUuid())
                .addAllContributorUuids(plan.getContributorUuidsList())
                .setResidualCoverageSha256(plan.getResidualCoverageSha256())
                .setEqualsI64(equality).setPhysicalRows(plan.getPhysicalRows())
                .setExactReadReceipts(wire.toBuilder().addAllPhysicalProjection(plan.getPhysicalProjectionList()))
                .build();
        requireSelection(selection, catalog, profile);
        return selection;
    }

    /** Decode wire consistency only. This is not a Worker/deployment qualification or authority to grant reads. */
    public static NativeDatasetReadReceiptCodec.SelectedReadReceipts requireSelection(
            LanceScalarIndexReadSelection selection, CatalogExecutionBinding catalog) {
        return requireSelection(selection, catalog, NativeScalarIndexReadProfile.SINGLE);
    }

    /** Validate the selected immutable receipts under the independently qualified wire form. */
    public static NativeDatasetReadReceiptCodec.SelectedReadReceipts requireSelection(
            LanceScalarIndexReadSelection selection, CatalogExecutionBinding catalog,
            NativeScalarIndexReadProfile profile) {
        if (!selection.getUnknownFields().asMap().isEmpty() || !selection.hasAcceptedSnapshot()
                || !selection.hasExactReadReceipts() || !selection.hasFieldId() || selection.getFieldId() < 0
                || !validField(selection.getFieldName()) || !selection.hasEqualsI64()
                || !exactRoster(profile, selection.getSegmentUuid(), selection.getContributorUuidsList())
                || !exactResidual(profile, selection.getResidualCoverageSha256())
                || selection.getPhysicalRows() <= 0
                || selection.getPhysicalRows() > MAX_ROWS || selection.getExactReadReceipts().getObjectsCount() <= 0
                || selection.getExactReadReceipts().getObjectsCount() > MAX_SELECTED_OBJECTS
                || !selection.getExactReadReceipts().getPhysicalProjectionList().contains(selection.getFieldName())) {
            throw invalid("Scalar read requires its original exact field and complete selected receipt cohort");
        }
        NativeDatasetReadPlanCodec.requireProjection(selection.getExactReadReceipts().getPhysicalProjectionList());
        return NativeDatasetReadReceiptCodec.decodeSelection(selection.getExactReadReceipts(),
                source(selection.getAcceptedSnapshot(), catalog, profile), Optional.empty());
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
                || !read.hasBaseSchema() || read.hasAdvancedExtension() || read.hasProjection()
                || read.hasFilter() || read.hasBestEffortFilter()) {
            throw invalid("Scalar predicate differs from its original unmodified named physical source");
        }
        var fields = SubstraitRelationLayout.topLevelNames(read.getBaseSchema());
        NativeDatasetReadPlanCodec.requireProjection(fields);
        if (read.getBaseSchema().getStruct().getTypesCount() != fields.size()
                || read.getBaseSchema().getStruct().getTypesList().stream().anyMatch(type -> !type.hasI64())) {
            throw invalid("Scalar read differs from its original fixed-width base schema");
        }
        if (!read.getCommon().hasEmit()) return fields;
        // The filter addresses emitted ordinals. Only select if they match the
        // actual Velox scan projection exactly, including its field order.
        var ordinals = SubstraitRelationLayout.outputMapping(read.getCommon(), fields.size());
        var projected = NativeDatasetReadPlanCodec.physicalReadFields(read);
        if (ordinals.isEmpty() || !ordinals.stream().map(fields::get).toList().equals(projected)) {
            throw invalid("Scalar filter differs from the lowered physical scan projection");
        }
        return projected;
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
        return split(sourceId, selection, original, NativeScalarIndexReadProfile.SINGLE);
    }

    /** Keep the exact selected qualified roster bound to the original query predicate. */
    public static DataSplit split(String sourceId, LanceScalarIndexReadSelection selection, Plan original,
            NativeScalarIndexReadProfile profile) {
        var accepted = selection.getAcceptedSnapshot();
        requireSelection(selection, accepted.getCatalog(), profile);
        requireOriginalPredicate(original, sourceId, selection);
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("lance", sourceId,
                Long.toString(accepted.getVersion()), dataObjectId(selection), accepted.getDatasetUri(), 0, 0, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                        .setLanceScalarIndex(selection).build())).toBuilder().setCatalog(accepted.getCatalog()).build();
    }

    private static AcceptedSourceSnapshot source(org.pangrova.protocol.v2.AcceptedSourceSnapshotRef wire,
            CatalogExecutionBinding catalog, NativeScalarIndexReadProfile profile) {
        var source = SourceSnapshotCodec.decode(wire, catalog);
        if (!profile.accepts(source.datasetUri()) || source.exactRevisionScopeSha256().isEmpty()
                || !SourceSnapshotCodec.encode(source, catalog).equals(wire)) {
            throw invalid("Scalar read requires its original root-local retained provider cohort");
        }
        return source;
    }

    private static boolean validField(String name) {
        return !name.isEmpty() && name.length() <= MAX_FIELD_NAME_LENGTH && name.chars().allMatch(ch -> ch == '_'
                || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9');
    }

    private static void requireLimit(NativeScalarIndexReadProfile profile, LanceScalarIndexReadPlanRequest request) {
        boolean multi = profile.contributors() > 1;
        if (request.hasMaxIndexContributors() != multi
                || (multi && request.getMaxIndexContributors() != profile.contributors())
                || request.getExactResidual() != (profile == NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL)) {
            throw invalid("Scalar plan contributor count differs from its original read profile");
        }
    }

    private static boolean exactResidual(NativeScalarIndexReadProfile profile, ByteString coverage) {
        return profile == NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL ? coverage.size() == 32 : coverage.isEmpty();
    }

    private static boolean exactRoster(NativeScalarIndexReadProfile profile, ByteString single,
            List<ByteString> contributors) {
        if (profile.contributors() == 1) {
            return single.size() == 16 && contributors.isEmpty();
        }
        if (!single.isEmpty() || contributors.size() != profile.contributors()) return false;
        var order = ByteString.unsignedLexicographicalComparator();
        for (int i = 0; i < contributors.size(); i++) {
            var current = contributors.get(i);
            if (current.size() != 16 || i > 0 && order.compare(contributors.get(i - 1), current) >= 0) {
                return false;
            }
        }
        return true;
    }

    private static IllegalArgumentException invalid(String message) { return new IllegalArgumentException(message); }
}
