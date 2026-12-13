package org.pangrova.coordinator.indexing.ddl;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.AdvancedExtension;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.Type;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.LanceOfficialIndexReadIntent;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/** Adds ranked semantics to a protected exact read, never to caller-supplied execution bytes. */
@Internal
public final class OfficialRankedReadPlan {
    private OfficialRankedReadPlan() {}

    /** Binds only a complete, single-source protected projection. Read-pin and Worker admission remain separate. */
    public static Plan bind(AuthorizedRelation relation, AcceptedSourceSnapshot accepted,
            LanceOfficialIndexReadIntent intent) {
        if (!relation.splitIndependent() || relation.sources().size() != 1
                || relation.stageGraph().stages().size() != 1 || !relation.stageGraph().transfers().isEmpty()
                || !relation.outputNames().equals(intent.getPhysicalProjectionList())) {
            throw invalid();
        }
        var source = relation.sources().get(0);
        var selected = source.readBinding().orElseThrow(OfficialRankedReadPlan::invalid);
        if (!source.qualifiedName().equals(intent.getSourceId())
                || source.relationAuthority().relation().metadataKind().isPresent()
                || selected.snapshotId().orElse(-1) != accepted.version()
                || !source.catalogName().equals(accepted.deployment().catalog())
                || !accepted.datasetUri().startsWith("s3://") || accepted.exactRevisionScopeSha256().isEmpty()) {
            throw invalid();
        }
        var identity = selected.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                .or(selected.handle()::tableIdentity).orElseThrow(OfficialRankedReadPlan::invalid);
        if (!accepted.tableId().equals(identity.formatTableUuid())
                || !accepted.datasetUri().equals(identity.location())
                || !HexFormat.of().formatHex(accepted.schemaSha256()).equals(identity.schemaFingerprint())) {
            throw invalid();
        }
        if (selected.schemaIdentity().filter(declaration -> declaration.fields().stream().noneMatch(field ->
                field.name().equals(intent.getFieldName())
                        && field.fieldId().orElse(-1) == intent.getFieldId())).isPresent()) {
            throw invalid();
        }
        var permissions = relation.requireReadPermissions();
        var scope = permissions.get(0);
        if (!scope.columns().containsAll(intent.getPhysicalProjectionList())
                || scope.observedPolicy().rowFilter().isPresent()
                || scope.observedPolicy().columnMasks().values().stream().anyMatch(java.util.Optional::isPresent)) {
            throw new AuthorizationDeniedException("Official ranked read requires untransformed authorized columns");
        }
        final Plan original;
        try {
            original = SubstraitPlanCodec.parse(relation.planBytes());
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed protected official ranked source", invalid);
        }
        return bindDirect(original, intent);
    }

    static Plan bindDirect(Plan original, LanceOfficialIndexReadIntent intent) {
        if (original.getRelationsCount() != 1 || !original.getRelations(0).hasRoot()
                || !original.getUnknownFields().asMap().isEmpty() || original.hasAdvancedExtensions()) {
            throw invalid();
        }
        var root = original.getRelations(0).getRoot();
        if (!root.getNamesList().equals(intent.getPhysicalProjectionList())) throw invalid();
        var raw = project(root.getInput());
        var read = raw.read();
        if (!read.hasNamedTable() || !read.hasBaseSchema() || read.hasAdvancedExtension()
                || !read.getUnknownFields().asMap().isEmpty() || read.hasFilter()
                || read.hasBestEffortFilter() || read.hasProjection() || read.getCommon().hasEmit()) {
            throw invalid();
        }
        NamedStruct projected = raw.ordinals().isEmpty() ? read.getBaseSchema()
                : SubstraitRelationLayout.projectSchema(read.getBaseSchema(), raw.ordinals());
        if (!SubstraitRelationLayout.topLevelNames(projected).equals(intent.getPhysicalProjectionList())) {
            throw invalid();
        }
        var score = NativeOfficialIndexReadCodec.scoreColumn(intent.getSpec());
        var output = projected.toBuilder().addNames(score).setStruct(projected.getStruct().toBuilder()
                .addTypes(Type.newBuilder().setFp32(Type.FP32.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED))));
        var ranked = Rel.newBuilder().setRead(read.toBuilder().setBaseSchema(output)
                .setAdvancedExtension(AdvancedExtension.newBuilder().setEnhancement(Any.pack(intent))));
        var bound = original.toBuilder().setRelations(0, original.getRelations(0).toBuilder().setRoot(
                root.toBuilder().setInput(ranked).addNames(score))).build();
        NativeOfficialIndexReadCodec.inspect(bound);
        return bound;
    }

    private static Projection project(Rel original) {
        if (original.hasRead()) return new Projection(original.getRead(), List.of());
        var projection = original.getProject();
        if (!original.hasProject() || !projection.getInput().hasRead() || projection.getExpressionsCount() != 0
                || projection.hasAdvancedExtension() || !projection.getUnknownFields().asMap().isEmpty()
                || !projection.getCommon().hasEmit()) {
            throw invalid();
        }
        var read = projection.getInput().getRead();
        var ordinals = projection.getCommon().getEmit().getOutputMappingList();
        int count = read.getBaseSchema().getStruct().getTypesCount();
        Set<Integer> distinct = new HashSet<>(ordinals);
        if (ordinals.isEmpty() || distinct.size() != ordinals.size()
                || ordinals.stream().anyMatch(ordinal -> ordinal < 0 || ordinal >= count)) {
            throw invalid();
        }
        return new Projection(read, ordinals);
    }

    private record Projection(ReadRel read, List<Integer> ordinals) {}

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Official ranked read differs from its original protected projection");
    }
}
