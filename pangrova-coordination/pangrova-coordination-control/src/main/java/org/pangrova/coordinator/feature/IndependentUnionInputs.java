package org.pangrova.coordinator.feature;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.substrait.proto.Expression;
import io.substrait.proto.Rel;
import io.substrait.proto.SetRel;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Structural proof for independently allocating an ordinary protected UNION ALL stage. */
final class IndependentUnionInputs {
    private IndependentUnionInputs() {}

    /** A branch retains its original protected wire relation rather than reconstructing its SELECT. */
    record Branch(int ordinal, String sourceId, Rel relation) {}

    /**
     * Only distinct, independently evaluated named sources are admitted. No new scan or expression
     * is introduced; the original UNION ALL stage still runs on every compiler-selected partition.
     * Functions without a replay proof, nested set operations and other stateful relations retain
     * the original allocation rule.
     */
    static Optional<List<Branch>> prove(byte[] planBytes, Set<String> expectedSources) {
        try {
            var plan = SubstraitPlanCodec.parse(planBytes);
            if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot() || !localFields(plan)) {
                return Optional.empty();
            }
            var root = plan.getRelations(0).getRoot().getInput();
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
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Independent union must be a server-compiled plan", failure);
        }
    }

    private static Optional<String> linearSource(Rel relation) {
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
        return Optional.of(String.join(".", read.getNamedTable().getNamesList()));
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
