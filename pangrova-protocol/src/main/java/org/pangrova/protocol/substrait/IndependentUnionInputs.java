package org.pangrova.protocol.substrait;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.substrait.proto.Expression;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SetRel;
import io.substrait.proto.Plan;
import org.pangrova.common.api.annotation.Internal;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Structural proof for independently allocating an ordinary protected UNION ALL stage. */
@Internal
public final class IndependentUnionInputs {
    private IndependentUnionInputs() {}

    /** A branch retains its original protected wire relation rather than reconstructing its SELECT. */
    public record Branch(int ordinal, String sourceId, Rel relation) {}

    /**
     * Only distinct, independently evaluated named sources are admitted. No new scan or expression
     * is introduced; the original UNION ALL stage still runs on every compiler-selected partition.
     * Functions without a replay proof, nested set operations and other stateful relations retain
     * the original allocation rule.
     */
    public static Optional<List<Branch>> prove(byte[] planBytes, Set<String> expectedSources) {
        return prove(parseIndependentPlan(planBytes), expectedSources, false);
    }

    /**
     * A graph-validated hash exchange routes output rows after each local UNION ALL. It can
     * preserve split independence without authorizing physical selection of individual branches.
     * The caller must execute the complete original producer, including its exchange.
     */
    public static Optional<List<Branch>> proveAllocation(byte[] planBytes, Set<String> expectedSources) {
        return prove(parseIndependentPlan(planBytes), expectedSources, true);
    }

    private static Plan parseIndependentPlan(byte[] planBytes) {
        try {
            return SubstraitPlanCodec.parse(planBytes);
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Independent union must be a server-compiled plan", failure);
        }
    }

    private static Optional<List<Branch>> prove(Plan plan, Set<String> expectedSources, boolean allocation) {
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot() || !localFields(plan)) {
            return Optional.empty();
        }
        var root = plan.getRelations(0).getRoot().getInput();
        if (allocation && root.hasExchange()) {
            var exchange = root.getExchange();
            if (!exchange.hasScatterByFields() || exchange.getScatterByFields().getFieldsCount() == 0
                    || exchange.getPartitionCount() < 1 || exchange.getCommon().hasEmit()) {
                return Optional.empty();
            }
            root = exchange.getInput();
        }
        if (!root.hasSet() || root.getSet().getOp() != SetRel.SetOp.SET_OP_UNION_ALL
                || root.getSet().getInputsCount() < 2) {
            return Optional.empty();
        }
        var observed = new HashSet<String>();
        var branches = new ArrayList<Branch>();
        for (Rel input : root.getSet().getInputsList()) {
            var source = linearSource(input);
            if (source.isEmpty() || !observed.add(source.orElseThrow())) return Optional.empty();
            branches.add(new Branch(branches.size(), source.orElseThrow(), input));
        }
        return observed.equals(expectedSources) ? Optional.of(List.copyOf(branches)) : Optional.empty();
    }

    /** Exact one-branch wire used only after the complete admitted occurrence set has been proved. */
    public static byte[] branchPlan(byte[] admittedPlan, Set<String> expectedSources, int ordinal) {
        var physical = physicalBranches(admittedPlan, expectedSources);
        return physical.serialize(physical.roots().get(ordinal));
    }

    /** Reuses the original parsed plan and output schema across all physical occurrence specializations. */
    public static List<byte[]> branchPlans(byte[] admittedPlan, Set<String> expectedSources) {
        var physical = physicalBranches(admittedPlan, expectedSources);
        return physical.roots().stream().map(physical::serialize).toList();
    }

    private static PhysicalBranches physicalBranches(byte[] admittedPlan, Set<String> expectedSources) {
        Plan plan = parseIndependentPlan(admittedPlan);
        var branches = prove(plan, expectedSources, false).orElseThrow(
                () -> new IllegalArgumentException("Physical source pages require a proven independent union"));
        var root = plan.getRelations(0).getRoot();
        var set = root.getInput().getSet();
        if (set.hasCommon() && set.getCommon().hasEmit()) {
            throw new IllegalArgumentException("Independent physical union requires direct output fields");
        }
        var schema = SubstraitRelationLayout.rootSchema(root);
        var validated = new ArrayList<RelRoot>(branches.size());
        for (var branch : branches) {
            var selected = root.toBuilder().setInput(branch.relation()).build();
            if (!schema.equals(SubstraitRelationLayout.rootSchema(selected))) {
                throw new IllegalArgumentException("Independent physical branch must preserve the union output schema");
            }
            validated.add(selected);
        }
        // The eventual page must be able to attach its own locator. Keep this check out of
        // the ordinary union proof, since SQL and training snapshots may use these names.
        if (SubstraitRelationLayout.containsPhysicalLocatorName(root.getNamesList())) {
            throw new IllegalArgumentException("Physical union output already uses the row locator name");
        }
        for (var branch : branches) {
            var read = linearRead(branch.relation()).orElseThrow();
            if (SubstraitRelationLayout.containsPhysicalLocatorName(read.getBaseSchema().getNamesList())) {
                throw new IllegalArgumentException("Physical union source already uses the row locator name");
            }
        }
        return new PhysicalBranches(plan, List.copyOf(validated));
    }

    private record PhysicalBranches(Plan original, List<RelRoot> roots) {
        byte[] serialize(RelRoot selected) {
            return original.toBuilder().setRelations(0,
                    original.getRelations(0).toBuilder().setRoot(selected)).build().toByteArray();
        }
    }

    private static Optional<String> linearSource(Rel relation) {
        return linearRead(relation).map(read -> String.join(".", read.getNamedTable().getNamesList()));
    }

    private static Optional<ReadRel> linearRead(Rel relation) {
        Rel current = relation;
        while (current.hasFilter() || current.hasProject()) {
            current = current.hasFilter() ? current.getFilter().getInput() : current.getProject().getInput();
        }
        if (!current.hasRead()) return Optional.empty();
        var read = current.getRead();
        if (!read.hasNamedTable() || read.getNamedTable().getNamesCount() != 3 || !read.hasBaseSchema()
                || read.hasProjection() || read.getNamedTable().getNamesList().stream().anyMatch(String::isBlank)) {
            return Optional.empty();
        }
        return Optional.of(read);
    }

    /**
     * This first cohort uses only structural, row-local expressions (including direct emit maps).
     * Unknown/advanced extension semantics and scalar functions lack the necessary replay proof.
     */
    private static boolean localFields(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) return false;
        if (message instanceof Expression expression && !structuralExpression(expression)) return false;
        for (var entry : message.getAllFields().entrySet()) {
            var field = entry.getKey();
            if (field.getName().equals("advanced_extension") || field.getName().equals("advanced_extensions")) {
                return false;
            }
            if (field.getJavaType() != Descriptors.FieldDescriptor.JavaType.MESSAGE) continue;
            if (entry.getValue() instanceof Message child && !localFields(child)) return false;
            if (entry.getValue() instanceof List<?> children) {
                for (Object child : children) {
                    if (!(child instanceof Message nested) || !localFields(nested)) return false;
                }
            }
        }
        return true;
    }

    private static boolean structuralExpression(Expression expression) {
        return switch (expression.getRexTypeCase()) {
            case LITERAL, SELECTION, CAST, IF_THEN -> true;
            default -> false;
        };
    }
}
