package org.pangrova.coordinator.feature;

import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Plan;
import io.substrait.proto.Rel;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;

import java.util.ArrayList;
import java.util.List;

/** Proves that a direct source row belongs to the original authorized Dataset projection. */
final class DatasetBlobSourceAdmission {
    private DatasetBlobSourceAdmission() {}

    /** Do not expose a bounded media result whose original Dataset hold has expired or vanished. */
    static void requireReadableAt(java.time.Instant expiresAt, java.time.Instant now, Runnable requireOriginalHold) {
        if (!expiresAt.isAfter(now)) {
            throw new IllegalStateException("Retained Dataset Blob is no longer readable");
        }
        requireOriginalHold.run();
    }

    /** First serving cohort: one all-rows source and direct fields only; filtered membership stays closed. */
    static void requireRawProjection(AuthorizedRelation relation, QualifiedTableName source, String column) {
        var permissions = relation.requireReadPermissions();
        if (!relation.splitIndependent() || permissions.size() != 1
                || !permissions.get(0).table().equals(source)
                || !permissions.get(0).columns().contains(column)
                || permissions.get(0).observedPolicy().rowFilter().isPresent()
                || permissions.get(0).observedPolicy().columnMasks().values().stream()
                        .anyMatch(java.util.Optional::isPresent)) {
            throw new IllegalArgumentException("Dataset Blob requires a single untransformed source projection");
        }
        try {
            requireDirectOutput(SubstraitPlanCodec.parse(relation.planBytes()),
                    List.of(source.catalog(), source.schema(), source.table()), relation.outputNames(), column);
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Malformed protected Dataset Blob projection", failure);
        }
    }

    static void requireDirectOutput(Plan plan, List<String> source, List<String> outputNames,
            String column) {
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
            throw new IllegalArgumentException("Dataset Blob requires one protected plan root");
        }
        var root = plan.getRelations(0).getRoot();
        var fields = directFields(root.getInput(), source);
        var names = SubstraitRelationLayout.topLevelNames(SubstraitRelationLayout.rootSchema(root));
        int ordinal = names.indexOf(column);
        if (!names.equals(outputNames) || names.size() != fields.size() || ordinal < 0
                || names.lastIndexOf(column) != ordinal || !column.equals(fields.get(ordinal))) {
            throw new IllegalArgumentException("Dataset Blob field is not a directly projected source field");
        }
    }

    private static List<String> directFields(Rel relation, List<String> source) {
        if (relation.hasRead()) {
            var read = relation.getRead();
            if (!read.hasNamedTable() || !read.getNamedTable().getNamesList().equals(source)
                    || !read.hasBaseSchema() || read.hasFilter() || read.hasBestEffortFilter()
                    || read.hasProjection()) {
                throw new IllegalArgumentException("Dataset Blob source must be an unfiltered exact named read");
            }
            var fields = SubstraitRelationLayout.topLevelNames(read.getBaseSchema());
            return SubstraitRelationLayout.outputMapping(read.getCommon(), fields.size())
                    .stream().map(fields::get).toList();
        }
        if (!relation.hasProject()) {
            throw new IllegalArgumentException("Dataset Blob does not support filtered or computed row membership");
        }
        var projection = relation.getProject();
        var sourceFields = directFields(projection.getInput(), source);
        var direct = new ArrayList<>(sourceFields);
        for (var expression : projection.getExpressionsList()) {
            var selection = expression.getSelection();
            var reference = selection.getDirectReference();
            var field = reference.getStructField();
            if (!expression.hasSelection() || !selection.hasRootReference() || !selection.hasDirectReference()
                    || !reference.hasStructField() || field.hasChild() || field.getField() < 0
                    || field.getField() >= sourceFields.size()) {
                throw new IllegalArgumentException("Dataset Blob projection must preserve the direct source field");
            }
            direct.add(sourceFields.get(field.getField()));
        }
        return SubstraitRelationLayout.outputMapping(projection.getCommon(), direct.size())
                .stream().map(direct::get).toList();
    }
}
