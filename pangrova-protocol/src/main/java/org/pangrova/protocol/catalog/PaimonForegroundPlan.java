package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.Expression;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;

/** Signed raw SELECT on one managed table: only an exact global sort and direct field projection can wrap the scan. */
final class PaimonForegroundPlan {
    private PaimonForegroundPlan() {}

    static void require(ByteString bytes, String source) {
        var plan = ManagedReadPlan.parse(bytes);
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()
                || plan.hasAdvancedExtensions() || !plan.getUnknownFields().asMap().isEmpty()) throw denied();
        var root = plan.getRelations(0).getRoot();
        if (root.getInput().hasAggregate()) {
            ManagedReadPlan.requireCount(bytes, source);
            return;
        }
        if (plan.getExtensionUrnsCount() != 0 || plan.getExtensionsCount() != 0
                || root.getNamesCount() == 0 || !root.getUnknownFields().asMap().isEmpty()
                || columns(root.getInput(), source, 0) != root.getNamesCount()) throw denied();
    }

    private static int columns(Rel relation, String source, int depth) {
        if (depth > 4 || !relation.getUnknownFields().asMap().isEmpty()) throw denied();
        if (relation.hasRead()) {
            var read = relation.getRead();
            ManagedReadPlan.requireNamedTable(read, source);
            int fields = read.getBaseSchema().getStruct().getTypesCount();
            if (fields < 1 || read.getBaseSchema().getNamesCount() != fields
                    || !read.getUnknownFields().asMap().isEmpty()) throw denied();
            return mapped(read.getCommon(), fields);
        }
        if (relation.hasProject()) {
            var project = relation.getProject();
            if (project.hasAdvancedExtension() || !project.getUnknownFields().asMap().isEmpty()) throw denied();
            int fields = columns(project.getInput(), source, depth + 1);
            for (var slot : project.getExpressionsList()) requireField(slot, fields);
            return mapped(project.getCommon(), Math.addExact(fields, project.getExpressionsCount()));
        }
        if (relation.hasSort()) {
            var sort = relation.getSort();
            int fields = columns(sort.getInput(), source, depth + 1);
            if (sort.hasAdvancedExtension() || !sort.getUnknownFields().asMap().isEmpty()
                    || sort.getSortsCount() == 0 || sort.getSortsCount() > fields) throw denied();
            for (var item : sort.getSortsList()) {
                requireField(item.getExpr(), fields);
                switch (item.getDirection()) {
                    case SORT_DIRECTION_ASC_NULLS_FIRST, SORT_DIRECTION_ASC_NULLS_LAST,
                            SORT_DIRECTION_DESC_NULLS_FIRST, SORT_DIRECTION_DESC_NULLS_LAST -> { }
                    default -> throw denied();
                }
                if (!item.getUnknownFields().asMap().isEmpty()) throw denied();
            }
            return mapped(sort.getCommon(), fields);
        }
        throw denied();
    }

    private static int mapped(RelCommon common, int fields) {
        if (!common.getUnknownFields().asMap().isEmpty() || common.hasAdvancedExtension()) throw denied();
        if (!common.hasEmit()) return fields;
        var ordinals = common.getEmit().getOutputMappingList();
        if (ordinals.isEmpty() || ordinals.stream().anyMatch(i -> i < 0 || i >= fields)) throw denied();
        return ordinals.size();
    }

    private static void requireField(Expression expression, int fields) {
        if (!expression.hasSelection() || !expression.getSelection().hasRootReference()
                || !expression.getSelection().getDirectReference().hasStructField()
                || !expression.getUnknownFields().asMap().isEmpty()) throw denied();
        var slot = expression.getSelection().getDirectReference().getStructField();
        if (slot.hasChild() || slot.getField() < 0 || slot.getField() >= fields) throw denied();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one original Paimon projection, sort or count");
    }
}
