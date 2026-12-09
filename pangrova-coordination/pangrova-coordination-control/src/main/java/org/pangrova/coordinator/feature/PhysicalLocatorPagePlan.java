package org.pangrova.coordinator.feature;

import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Expression;
import io.substrait.proto.FetchRel;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.Plan;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SortField;
import io.substrait.proto.SortRel;
import io.substrait.proto.Type;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import java.util.List;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Set;
import java.util.Optional;
import io.substrait.proto.NamedStruct;
import org.pangrova.protocol.function.catalog.FunctionCatalogView;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.planner.generation.PhysicalRowLocatorPlanAugmenter;
import org.pangrova.planner.generation.PhysicalRowLocatorProjection;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.function.declaration.FunctionBindingDeclarations;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.FunctionKind;

/**
 * A bounded, sparse keyset page over exactly one physical object. The trusted caller must independently
 * prove immutable object membership and a unique Native locator. No admission or cursor is created here.
 */
final class PhysicalLocatorPagePlan {
    static final int MAX_PAGE_ROWS = 4096;
    static final long BEFORE_FIRST = -1;
    private static final Set<String> PAGE_RELATIONS = Set.of(
            "ReadRel", "FilterRel", "ProjectRel", "SortRel", "FetchRel");
    private static final Set<String> PAGE_EXPRESSIONS = Set.of("FieldReference", "ScalarFunction", "Literal");
    private static final String COMPARISON = FunctionBindingDeclarations.canonicalUrn(
            FunctionKind.FUNCTION_KIND_SCALAR, "comparison", "gt");
    private static final String SIGNATURE = "gt:i64_i64";
    private static final int MAX_ANCHOR = 1_000_000;

    private final Plan template;
    private final int comparisonAnchor;

    PhysicalLocatorPagePlan(byte[] protectedBytes, List<String> source) {
        try {
            var augmented = PhysicalRowLocatorPlanAugmenter.prepend(protectedBytes, source);
            var builder = SubstraitPlanCodec.parse(augmented).toBuilder();
            comparisonAnchor = registerComparison(builder);
            template = builder.build();
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Augmented locator plan is invalid", failure);
        }
    }

    /** Compile once per reopened exact plan. Variable page bounds do not require reparsing the protected plan. */
    static PhysicalLocatorPagePlan forRelation(AuthorizedRelation relation) {
        if (!relation.splitIndependent() || relation.sources().size() != 1
                || relation.stageGraph().stages().size() != 1 || !relation.stageGraph().transfers().isEmpty()) {
            throw new IllegalArgumentException("Locator page requires a deterministic one-source projection/filter");
        }
        var source = relation.sources().get(0);
        return new PhysicalLocatorPagePlan(relation.planBytes(),
                List.of(source.catalogName(), source.schemaName(), source.tableName()));
    }

    /**
     * Admission uses the selected Worker's real ordinary relation/function inventory. This checks
     * the page transformation, not a format-specific locator qualification or public serving capability.
     * Native admission remains authoritative for the complete protected plan and exact source.
     */
    static boolean supportsPage(CapabilityInventory inventory) {
        if (!inventory.getSupportedSubstraitRelTypesList().containsAll(PAGE_RELATIONS)
                || !inventory.getSupportedSubstraitExpressionTypesList().containsAll(PAGE_EXPRESSIONS)) {
            return false;
        }
        try {
            var catalog = new FunctionCatalogView(inventory);
            var function = catalog.definition(FunctionKind.FUNCTION_KIND_SCALAR, COMPARISON, "gt").getRef();
            if (!catalog.isAvailable(function)) return false;
            var position = Type.newBuilder().setI64(Type.I64.newBuilder()
                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
            var inputs = NamedStruct.newBuilder().addNames("position").addNames("after")
                    .setStruct(Type.Struct.newBuilder().addTypes(position).addTypes(position)).build();
            var binding = catalog.bindScalar(function, inputs, Set.of(1), Optional.empty());
            return binding.binding().output().hasBool();
        } catch (IllegalArgumentException failure) {
            return false;
        }
    }

    /** Final application projection, separate from all original protected source expressions and the locator. */
    record Projection(List<String> columns, List<Integer> ordinals) {
        Projection {
            columns = List.copyOf(columns);
            ordinals = List.copyOf(ordinals);
        }

        static Projection resolve(List<String> original, List<String> selected) {
            if (selected.isEmpty() || selected.size() > original.size()) {
                throw new IllegalArgumentException("Physical page requires a bounded Dataset projection");
            }
            var available = new HashMap<String, Integer>();
            for (int index = 0; index < original.size(); index++) {
                if (available.put(original.get(index), index) != null) {
                    throw new IllegalArgumentException("Dataset output column names must be unique");
                }
            }
            var ordinals = new ArrayList<Integer>(selected.size());
            for (String column : selected) {
                Integer ordinal = available.remove(column);
                if (ordinal == null) {
                    throw new IllegalArgumentException("Unknown or repeated physical Dataset output column");
                }
                ordinals.add(ordinal);
            }
            return new Projection(selected, ordinals);
        }

        /** Logical column indexes are still unshifted; DatasetReadPageTasks prepends the locator. */
        List<ResultColumnLogicalType> logicalTypes(List<ResultColumnLogicalType> original) {
            var byIndex = new HashMap<Integer, ResultColumnLogicalType>();
            for (var type : original) byIndex.put(type.getColumnIndex(), type);
            var selected = new ArrayList<ResultColumnLogicalType>();
            for (int index = 0; index < ordinals.size(); index++) {
                var type = byIndex.get(ordinals.get(index));
                if (type != null) selected.add(type.toBuilder().setColumnIndex(index).build());
            }
            return List.copyOf(selected);
        }
    }

    byte[] page(long afterExclusive, int maxRows) {
        var schema = SubstraitRelationLayout.rootSchema(template.getRelations(0).getRoot());
        var original = SubstraitRelationLayout.topLevelNames(schema);
        return page(afterExclusive, maxRows, original.subList(1, original.size()));
    }

    byte[] page(long afterExclusive, int maxRows, List<String> columns) {
        if (afterExclusive < BEFORE_FIRST || maxRows <= 0 || maxRows > MAX_PAGE_ROWS) {
            throw new IllegalArgumentException("Physical locator page bounds are invalid");
        }
        var root = template.getRelations(0).getRoot();
        var schema = SubstraitRelationLayout.rootSchema(root);
        var full = SubstraitRelationLayout.topLevelNames(schema);
        var original = full.subList(1, full.size());
        var selected = Projection.resolve(original, columns);
        boolean subset = !selected.columns().equals(original);
        var ordinals = new ArrayList<Integer>(selected.ordinals().size() + 1);
        ordinals.add(0);
        selected.ordinals().forEach(index -> ordinals.add(Math.addExact(index, 1)));
        // Prune only where the original protected map and exact output schema can be preserved.
        var narrowed = subset && !template.hasAdvancedExtensions() && template.getUnknownFields().asMap().isEmpty()
                ? PhysicalRowLocatorProjection.narrow(root, ordinals) : Optional.<RelRoot>empty();
        root = narrowed.orElse(root);
        var key = SubstraitRelationLayout.rootFieldReference(0);
        var after = Expression.newBuilder().setScalarFunction(Expression.ScalarFunction.newBuilder()
                .setFunctionReference(comparisonAnchor)
                .setOutputType(Type.newBuilder().setBool(Type.Boolean.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                .addArguments(FunctionArgument.newBuilder().setValue(key))
                .addArguments(FunctionArgument.newBuilder().setValue(literal(afterExclusive))));
        var filter = Rel.newBuilder().setFilter(FilterRel.newBuilder()
                .setInput(root.getInput()).setCondition(after));
        var sort = Rel.newBuilder().setSort(SortRel.newBuilder().setInput(filter)
                .addSorts(SortField.newBuilder().setExpr(key)
                        .setDirection(SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_LAST)));
        // The current Native converter lowers Fetch(Sort(...)) into local partial/final TopN.
        // Output is bounded by a per-page keyset and retains sparse physical positions, not an OFFSET.
        var fetch = Rel.newBuilder().setFetch(FetchRel.newBuilder().setInput(sort)
                .setOffsetExpr(literal(0)).setCountExpr(literal(maxRows)));
        var pageRoot = root.toBuilder().setInput(fetch);
        if (subset && narrowed.isEmpty()) {
            // Unproven source narrowing retains the original scan and projects only its final outputs.
            var projected = SubstraitRelationLayout.projectSchema(schema, ordinals);
            pageRoot.setInput(Rel.newBuilder().setProject(ProjectRel.newBuilder().setInput(fetch)
                    .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder()
                            .addAllOutputMapping(ordinals))))).clearNames().addAllNames(projected.getNamesList());
        }
        return template.toBuilder().setRelations(0, template.getRelations(0).toBuilder().setRoot(pageRoot))
                .build().toByteArray();
    }

    private static Expression literal(long value) {
        return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(value)).build();
    }

    private static int registerComparison(Plan.Builder plan) {
        int urn = -1;
        int nextUrn = 0;
        for (var entry : plan.getExtensionUrnsList()) {
            int anchor = entry.getExtensionUrnAnchor();
            nextUrn = Math.max(nextUrn, next(anchor));
            if (COMPARISON.equals(entry.getUrn())) urn = anchor;
        }
        if (urn < 0) {
            urn = nextUrn;
            plan.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(urn).setUrn(COMPARISON));
        }
        int nextFunction = 0;
        for (var entry : plan.getExtensionsList()) {
            if (!entry.hasExtensionFunction()) continue;
            var function = entry.getExtensionFunction();
            nextFunction = Math.max(nextFunction, next(function.getFunctionAnchor()));
            if (function.getExtensionUrnReference() == urn && SIGNATURE.equals(function.getName())) {
                return function.getFunctionAnchor();
            }
        }
        plan.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setExtensionUrnReference(urn)
                        .setFunctionAnchor(nextFunction).setName(SIGNATURE)));
        return nextFunction;
    }

    private static int next(int anchor) {
        if (anchor < 0 || anchor >= MAX_ANCHOR) {
            throw new IllegalArgumentException("Locator page plan exceeds extension anchor budget");
        }
        return anchor + 1;
    }
}
