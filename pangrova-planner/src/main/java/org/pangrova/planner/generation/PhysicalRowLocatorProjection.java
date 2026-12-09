package org.pangrova.planner.generation;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import io.substrait.proto.Expression;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.function.IntUnaryOperator;

/** Conservative source column pruning of an already protected linear physical locator plan. */
@Internal
public final class PhysicalRowLocatorProjection {
    private PhysicalRowLocatorProjection() {}

    /**
     * Retains the requested output ordinals, all predicates and all nontrivial computed expressions.
     * Plain passthrough aliases that need not be evaluated may be discarded. Nonlinear plans,
     * opaque extensions and unsupported reference scopes retain the original full scan instead.
     * This is an optimization of the admitted plan, not a new source or access decision.
     *
     * @param root root obtained from the existing authorized locator augmentation
     * @param outputs desired output ordinals in exact result order, including the locator
     * @return a narrower source plan when the transformation preserves its exact projected schema
     */
    public static Optional<RelRoot> narrow(RelRoot root, List<Integer> outputs) {
        var layout = SubstraitRelationLayout.describeTree(root.getInput());
        var expected = SubstraitRelationLayout.projectSchema(SubstraitRelationLayout.rootSchema(root), outputs);
        try {
            requireKnown(root);
            var result = prune(root.getInput(), outputs, layout);
            if (!result.narrowedSource()) return Optional.empty();
            var projected = root.toBuilder().setInput(result.relation()).clearNames()
                    .addAllNames(expected.getNamesList()).build();
            if (!expected.equals(SubstraitRelationLayout.rootSchema(projected))) {
                throw new IllegalStateException("Physical locator source pruning changed its result schema");
            }
            return Optional.of(projected);
        } catch (UnsupportedProjection unsupported) {
            return Optional.empty();
        }
    }

    private record Pruned(Rel relation, boolean narrowedSource) {}

    private static Pruned prune(Rel relation, List<Integer> outputs, SubstraitRelationLayout.LayoutTree layout) {
        requireKnown(relation);
        var common = SubstraitRelationLayout.common(relation);
        requireKnown(common);
        if (common.hasEmit()) requireKnown(common.getEmit());
        if (common.hasDirect()) requireKnown(common.getDirect());
        if (common.hasHint() || common.hasAdvancedExtension()) throw new UnsupportedProjection();
        var shape = layout.layout(relation);
        var direct = outputs.stream().map(shape.outputMapping()::get).toList();
        return switch (relation.getRelTypeCase()) {
            case READ -> pruneRead(relation, direct);
            case FILTER -> pruneFilter(relation, direct, layout);
            case PROJECT -> pruneProject(relation, direct, layout,
                    shape.expressionSchema().getStruct().getTypesCount());
            default -> throw new UnsupportedProjection();
        };
    }

    private static Pruned pruneRead(Rel relation, List<Integer> direct) {
        var read = relation.getRead();
        requireKnown(read);
        if (!read.hasNamedTable() || !read.hasBaseSchema() || read.hasProjection()
                || read.hasAdvancedExtension() || read.getNamedTable().hasAdvancedExtension()) {
            throw new UnsupportedProjection();
        }
        requireKnown(read.getNamedTable());
        var needed = new TreeSet<>(direct);
        if (read.hasFilter()) collect(read.getFilter(), needed);
        if (read.hasBestEffortFilter()) collect(read.getBestEffortFilter(), needed);
        var base = List.copyOf(needed);
        int width = read.getBaseSchema().getStruct().getTypesCount();
        var ordinals = ordinalMap(base, width);
        var builder = read.toBuilder().setBaseSchema(SubstraitRelationLayout.projectSchema(read.getBaseSchema(), base))
                .setCommon(emit(read.getCommon(), direct, ordinals));
        if (read.hasFilter()) builder.setFilter(remap(read.getFilter(), ordinals));
        if (read.hasBestEffortFilter()) builder.setBestEffortFilter(remap(read.getBestEffortFilter(), ordinals));
        return new Pruned(relation.toBuilder().setRead(builder).build(), base.size() < width);
    }

    private static Pruned pruneFilter(Rel relation, List<Integer> direct,
            SubstraitRelationLayout.LayoutTree layout) {
        var filter = relation.getFilter();
        requireKnown(filter);
        if (filter.hasAdvancedExtension()) throw new UnsupportedProjection();
        var needed = new TreeSet<>(direct);
        collect(filter.getCondition(), needed);
        var selected = List.copyOf(needed);
        var input = prune(filter.getInput(), selected, layout);
        var ordinals = ordinalMap(selected,
                layout.layout(filter.getInput()).outputSchema().getStruct().getTypesCount());
        var rewritten = filter.toBuilder().setInput(input.relation())
                .setCondition(remap(filter.getCondition(), ordinals))
                .setCommon(emit(filter.getCommon(), direct, ordinals));
        return new Pruned(relation.toBuilder().setFilter(rewritten).build(), input.narrowedSource());
    }

    private static Pruned pruneProject(Rel relation, List<Integer> direct,
            SubstraitRelationLayout.LayoutTree layout, int inputWidth) {
        var project = relation.getProject();
        requireKnown(project);
        if (project.hasAdvancedExtension()) throw new UnsupportedProjection();
        var neededInput = new TreeSet<Integer>();
        var neededExpressions = new TreeSet<Integer>();
        for (int ordinal : direct) {
            if (ordinal < inputWidth) neededInput.add(ordinal);
            else neededExpressions.add(ordinal - inputWidth);
        }
        for (int index = 0; index < project.getExpressionsCount(); index++) {
            var expression = project.getExpressions(index);
            // Do not suppress unused calculations: they may still be evaluated by the original
            // protected map. Only a direct incoming top-level field alias is safely discardable.
            if (!plainAlias(expression)) neededExpressions.add(index);
        }
        neededExpressions.forEach(index -> collect(project.getExpressions(index), neededInput));
        var selected = List.copyOf(neededInput);
        var input = prune(project.getInput(), selected, layout);
        var inputOrdinals = ordinalMap(selected, inputWidth);
        var expressions = List.copyOf(neededExpressions);
        var expressionOrdinals = ordinalMap(expressions, project.getExpressionsCount());
        IntUnaryOperator ordinals = old -> old < inputWidth ? inputOrdinals.applyAsInt(old)
                : Math.addExact(selected.size(), expressionOrdinals.applyAsInt(old - inputWidth));
        var rewritten = project.toBuilder().setInput(input.relation()).clearExpressions()
                .addAllExpressions(expressions.stream()
                        .map(index -> remap(project.getExpressions(index), inputOrdinals)).toList())
                .setCommon(emit(project.getCommon(), direct, ordinals));
        return new Pruned(relation.toBuilder().setProject(rewritten).build(), input.narrowedSource());
    }

    private static RelCommon emit(RelCommon common, List<Integer> direct, IntUnaryOperator ordinals) {
        return common.toBuilder().setEmit(RelCommon.Emit.newBuilder()
                .addAllOutputMapping(direct.stream().mapToInt(ordinals::applyAsInt).boxed().toList())).build();
    }

    private static IntUnaryOperator ordinalMap(List<Integer> retained, int oldWidth) {
        int[] mapping = new int[oldWidth];
        Arrays.fill(mapping, -1);
        for (int index = 0; index < retained.size(); index++) mapping[retained.get(index)] = index;
        return old -> {
            if (old < 0 || old >= oldWidth || mapping[old] < 0) {
                throw new IllegalStateException("Required physical locator ordinal was not retained");
            }
            return mapping[old];
        };
    }

    private static boolean plainAlias(Expression expression) {
        if (!expression.hasSelection()) return false;
        var selection = expression.getSelection();
        return selection.hasRootReference() && selection.hasDirectReference()
                && selection.getDirectReference().hasStructField()
                && !selection.getDirectReference().getStructField().hasChild()
                && expression.getUnknownFields().asMap().isEmpty()
                && selection.getUnknownFields().asMap().isEmpty()
                && selection.getRootReference().getUnknownFields().asMap().isEmpty()
                && selection.getDirectReference().getUnknownFields().asMap().isEmpty()
                && selection.getDirectReference().getStructField().getUnknownFields().asMap().isEmpty();
    }

    private static void collect(Expression expression, SortedSet<Integer> needed) {
        remap(expression, old -> {
            needed.add(old);
            return old;
        });
    }

    private static Expression remap(Expression expression, IntUnaryOperator ordinals) {
        requireKnown(expression);
        if (expression.hasSelection()) {
            var selection = expression.getSelection();
            requireKnown(selection);
            if (!selection.hasRootReference() || !selection.hasDirectReference()
                    || !selection.getDirectReference().hasStructField()) {
                throw new UnsupportedProjection();
            }
            requireKnown(selection.getRootReference());
            var direct = selection.getDirectReference();
            requireKnown(direct);
            var top = direct.getStructField();
            requireKnown(top);
            // The nested path is relative to the unchanged top-level value type.
            int ordinal = ordinals.applyAsInt(top.getField());
            if (ordinal == top.getField()) return expression;
            return expression.toBuilder().setSelection(selection.toBuilder()
                    .setDirectReference(direct.toBuilder().setStructField(top.toBuilder().setField(ordinal)))).build();
        }
        return switch (expression.getRexTypeCase()) {
            case LITERAL -> expression;
            // These envelopes have the same incoming row context. Scope-changing expressions
            // (lambda, subquery, contextual variables etc.) deliberately remain unoptimized.
            case SCALAR_FUNCTION, CAST, IF_THEN, NESTED, SWITCH_EXPRESSION, SINGULAR_OR_LIST, MULTI_OR_LIST ->
                    (Expression) remapChildren(expression, ordinals);
            default -> throw new UnsupportedProjection();
        };
    }

    private static Message remapChildren(Message message, IntUnaryOperator ordinals) {
        requireKnown(message);
        Message.Builder changed = null;
        for (var entry : message.getAllFields().entrySet()) {
            FieldDescriptor field = entry.getKey();
            if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) continue;
            if (field.isRepeated()) {
                for (int i = 0; i < message.getRepeatedFieldCount(field); i++) {
                    var child = (Message) message.getRepeatedField(field, i);
                    var replacement = remapChild(child, ordinals);
                    if (replacement != child) {
                        if (changed == null) changed = message.toBuilder();
                        changed.setRepeatedField(field, i, replacement);
                    }
                }
            } else {
                var child = (Message) entry.getValue();
                var replacement = remapChild(child, ordinals);
                if (replacement != child) {
                    if (changed == null) changed = message.toBuilder();
                    changed.setField(field, replacement);
                }
            }
        }
        return changed == null ? message : changed.build();
    }

    private static Message remapChild(Message child, IntUnaryOperator ordinals) {
        return child instanceof Expression value ? remap(value, ordinals) : remapChildren(child, ordinals);
    }

    private static void requireKnown(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) throw new UnsupportedProjection();
    }

    private static final class UnsupportedProjection extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }
}
