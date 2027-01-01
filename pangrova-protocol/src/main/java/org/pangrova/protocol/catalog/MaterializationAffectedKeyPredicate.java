package org.pangrova.protocol.catalog;

import io.substrait.proto.Expression;
import io.substrait.proto.Plan;
import io.substrait.proto.Type;
import org.pangrova.connector.api.enums.ChangeSetMode;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Independent typed proof of one keyed/CDC interval's dual predicates.
 *
 * <p>The base copy keeps only rows whose complete grouping key is outside the
 * signed membership; the target relation keeps only rows whose grouping key is
 * one of the exact signed tuples. Every comparison is total over NULL and the
 * two conditions describe exact syntactic complements in negation normal form.
 * Functions, field identities, literal types and canonical values are bounded
 * and derived only from the signed {@link MaterializationGroupedMembership}.</p>
 */
public final class MaterializationAffectedKeyPredicate {
    private static final String COMPARISON = "extension:io.substrait:functions_comparison";
    private static final String BOOLEAN = "extension:io.substrait:functions_boolean";
    private static final Pattern SIGNATURE = Pattern.compile("[a-z0-9]+(_[a-z0-9]+)*");
    private static final int MAX_KEYS = 16_384;
    private static final int MAX_EXPRESSION_BYTES = 256 * 1024;
    private static final int MAX_DEPTH = 64;

    private MaterializationAffectedKeyPredicate() {}

    /** Verify both interval predicates against the exact signed membership. */
    public static void require(ChangeSetMode mode, Plan plan, Expression baseCondition, Expression targetCondition,
            io.substrait.proto.NamedStruct schema, MaterializationGroupedMembership grouped) {
        if (mode != ChangeSetMode.AFFECTED_KEY && mode != ChangeSetMode.CDC) throw denied();
        if (grouped == null || grouped.fields().isEmpty() || grouped.keys().isEmpty()
                || grouped.keys().size() > MAX_KEYS || baseCondition == null || targetCondition == null
                || baseCondition.getSerializedSize() > MAX_EXPRESSION_BYTES
                || targetCondition.getSerializedSize() > MAX_EXPRESSION_BYTES
                || !plan.getUnknownFields().asMap().isEmpty() || plan.hasAdvancedExtensions()
                || schema == null || schema.getNamesCount() == 0
                || schema.getNamesCount() != schema.getStruct().getTypesCount()) {
            throw denied();
        }
        var functions = functions(plan);
        var layout = layout(schema, grouped);
        var used = new HashSet<Integer>();
        var expectedTarget = expectedTarget(layout, grouped);
        var parsedTarget = node(targetCondition, functions, layout, used, 0);
        var expectedBase = negation(expectedTarget);
        var parsedBase = node(baseCondition, functions, layout, used, 0);
        if (!canonical(expectedTarget).equals(canonical(parsedTarget))
                || !canonical(expectedBase).equals(canonical(parsedBase))
                || !used.equals(functions.keySet())) {
            throw denied();
        }
    }

    private record Field(int ordinal, String name, MaterializationGroupedMembership.Scalar scalar) {}

    private record Layout(List<Field> fields, Map<Integer, Field> byOrdinal, Map<String, Field> byName) {}

    private static Layout layout(io.substrait.proto.NamedStruct schema, MaterializationGroupedMembership grouped) {
        var names = schema.getNamesList();
        var types = schema.getStruct().getTypesList();
        var byName = new HashMap<String, Integer>();
        for (int ordinal = 0; ordinal < names.size(); ordinal++) {
            var name = names.get(ordinal);
            if (name == null || name.isEmpty() || byName.put(name, ordinal) != null) throw denied();
        }
        var selected = new ArrayList<Field>();
        var byOrdinal = new HashMap<Integer, Field>();
        var selectedByName = new HashMap<String, Field>();
        for (var field : grouped.fields()) {
            var ordinal = byName.get(field.name());
            if (ordinal == null || !compatible(types.get(ordinal), field.scalar())) throw denied();
            var exact = new Field(ordinal, field.name(), field.scalar());
            selected.add(exact);
            byName.put(field.name(), ordinal);
            if (byOrdinal.put(ordinal, exact) != null || selectedByName.put(field.name(), exact) != null) {
                throw denied();
            }
        }
        return new Layout(List.copyOf(selected), Map.copyOf(byOrdinal), Map.copyOf(selectedByName));
    }

    private static boolean compatible(Type type, MaterializationGroupedMembership.Scalar scalar) {
        if (!type.getUnknownFields().asMap().isEmpty()) return false;
        return switch (scalar) {
            case BOOLEAN -> type.hasBool() && type.getBool().getTypeVariationReference() == 0;
            case INTEGER -> type.hasI32() && type.getI32().getTypeVariationReference() == 0;
            case LONG -> type.hasI64() && type.getI64().getTypeVariationReference() == 0;
            case STRING -> type.hasString() && type.getString().getTypeVariationReference() == 0;
            case DATE -> type.hasDate() && type.getDate().getTypeVariationReference() == 0;
        };
    }

    private static Node expectedTarget(Layout layout, MaterializationGroupedMembership grouped) {
        var terms = new ArrayList<Node>();
        for (var key : grouped.keys()) {
            if (key.size() != layout.fields().size()) throw denied();
            var conditions = new ArrayList<Node>();
            for (int index = 0; index < key.size(); index++) {
                var field = layout.fields().get(index);
                var value = key.get(index);
                if (value == null) {
                    conditions.add(new Node.NullField(field.ordinal()));
                } else {
                    conditions.add(new Node.NotNullField(field.ordinal()));
                    conditions.add(new Node.Equal(field.ordinal(), value));
                }
            }
            terms.add(Node.and(conditions));
        }
        return Node.or(terms);
    }

    private sealed interface Node {
        record And(List<Node> operands) implements Node {}
        record Or(List<Node> operands) implements Node {}
        record NullField(int ordinal) implements Node {}
        record NotNullField(int ordinal) implements Node {}
        record Equal(int ordinal, String value) implements Node {}
        record NotEqual(int ordinal, String value) implements Node {}

        static Node and(List<Node> operands) {
            var flat = new ArrayList<Node>();
            for (var operand : operands) {
                if (operand instanceof And nested) flat.addAll(nested.operands());
                else flat.add(operand);
            }
            return normalized(true, flat);
        }

        static Node or(List<Node> operands) {
            var flat = new ArrayList<Node>();
            for (var operand : operands) {
                if (operand instanceof Or nested) flat.addAll(nested.operands());
                else flat.add(operand);
            }
            return normalized(false, flat);
        }

        private static Node normalized(boolean and, List<Node> operands) {
            if (operands.isEmpty()) throw denied();
            var unique = new TreeMap<String, Node>();
            for (var operand : operands) unique.put(canonical(operand), operand);
            var values = List.copyOf(unique.values());
            if (values.size() == 1) return values.get(0);
            return and ? new And(values) : new Or(values);
        }
    }

    private static Node negation(Node node) {
        if (node instanceof Node.NullField value) return new Node.NotNullField(value.ordinal());
        if (node instanceof Node.NotNullField value) return new Node.NullField(value.ordinal());
        if (node instanceof Node.Equal value) return new Node.NotEqual(value.ordinal(), value.value());
        if (node instanceof Node.NotEqual value) return new Node.Equal(value.ordinal(), value.value());
        if (node instanceof Node.And value) return Node.or(value.operands().stream()
                .map(MaterializationAffectedKeyPredicate::negation).toList());
        if (node instanceof Node.Or value) return Node.and(value.operands().stream()
                .map(MaterializationAffectedKeyPredicate::negation).toList());
        throw denied();
    }

    private static String canonical(Node node) {
        if (node instanceof Node.NullField value) return "null(" + value.ordinal() + ")";
        if (node instanceof Node.NotNullField value) return "not_null(" + value.ordinal() + ")";
        if (node instanceof Node.Equal value) return "eq(" + value.ordinal() + "," + frame(value.value()) + ")";
        if (node instanceof Node.NotEqual value) return "not_eq(" + value.ordinal() + "," + frame(value.value()) + ")";
        if (node instanceof Node.And value) return "and(" + String.join(",", value.operands().stream()
                .map(MaterializationAffectedKeyPredicate::canonical).toList()) + ")";
        if (node instanceof Node.Or value) return "or(" + String.join(",", value.operands().stream()
                .map(MaterializationAffectedKeyPredicate::canonical).toList()) + ")";
        throw denied();
    }

    private static String frame(String value) {
        return value.length() + ":" + value;
    }

    private sealed interface Value {}
    private record FieldValue(Field field) implements Value {}
    private record ConstValue(Kind kind, String canonical, MaterializationGroupedMembership.Scalar castHint)
            implements Value {}
    private record BoolValue(Node node) implements Value {}

    private enum Kind { BOOLEAN, INTEGER, LONG, STRING, DATE }

    private static Node node(Expression expression, Map<Integer, String> functions, Layout layout,
            Set<Integer> used, int depth) {
        var value = parseValue(expression, functions, layout, used, depth);
        if (value instanceof BoolValue bool) return bool.node();
        throw denied();
    }

    private static Value parseValue(Expression expression, Map<Integer, String> functions, Layout layout,
            Set<Integer> used, int depth) {
        if (depth > MAX_DEPTH || !expression.getUnknownFields().asMap().isEmpty()) throw denied();
        if (expression.hasCast()) {
            var cast = expression.getCast();
            if (!cast.toBuilder().clearInput().clearType().clearFailureBehavior().build()
                            .equals(Expression.Cast.getDefaultInstance())
                    || cast.getFailureBehavior() != Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION) {
                throw denied();
            }
            var hint = scalar(cast.getType());
            var inner = parseValue(cast.getInput(), functions, layout, used, depth + 1);
            if (inner instanceof ConstValue constant) {
                return new ConstValue(constant.kind(), constant.canonical(), hint);
            }
            if (inner instanceof FieldValue field) {
                if (field.field().scalar() != hint) throw denied();
                return field;
            }
            throw denied();
        }
        if (expression.hasSelection()) {
            return new FieldValue(field(expression.getSelection(), layout));
        }
        if (expression.hasLiteral()) {
            return literal(expression.getLiteral());
        }
        if (!expression.hasScalarFunction()) throw denied();
        var call = expression.getScalarFunction();
        var name = functions.get(call.getFunctionReference());
        if (name == null || !call.toBuilder().clearFunctionReference().clearArguments().clearOutputType()
                .build().equals(Expression.ScalarFunction.getDefaultInstance())
                || !validBool(call.getOutputType())
                || call.getArgumentsList().stream().anyMatch(arg -> !arg.hasValue()
                        || !arg.getUnknownFields().asMap().isEmpty())) {
            throw denied();
        }
        used.add(call.getFunctionReference());
        var args = call.getArgumentsList().stream().map(arg -> arg.getValue()).toList();
        if (name.equals("is_null") || name.equals("is_not_null")) {
            if (args.size() != 1) throw denied();
            var inner = parseValue(args.get(0), functions, layout, used, depth + 1);
            if (!(inner instanceof FieldValue field)) throw denied();
            return new BoolValue(name.equals("is_null")
                    ? new Node.NullField(field.field().ordinal())
                    : new Node.NotNullField(field.field().ordinal()));
        }
        if (name.equals("not")) {
            if (args.size() != 1) throw denied();
            var inner = node(args.get(0), functions, layout, used, depth + 1);
            return new BoolValue(negation(inner));
        }
        if (name.equals("and") || name.equals("or")) {
            if (args.size() < 2) throw denied();
            var children = new ArrayList<Node>();
            for (var arg : args) children.add(node(arg, functions, layout, used, depth + 1));
            return new BoolValue(name.equals("and") ? Node.and(children) : Node.or(children));
        }
        if (name.equals("equal") || name.equals("not_equal")) {
            if (args.size() != 2) throw denied();
            var left = parseValue(args.get(0), functions, layout, used, depth + 1);
            var right = parseValue(args.get(1), functions, layout, used, depth + 1);
            FieldValue field;
            ConstValue constant;
            if (left instanceof FieldValue lf && right instanceof ConstValue rc) {
                field = lf;
                constant = rc;
            } else if (left instanceof ConstValue lc && right instanceof FieldValue rf) {
                field = rf;
                constant = lc;
            } else {
                throw denied();
            }
            var canonical = convert(field.field().scalar(), constant);
            return new BoolValue(name.equals("equal")
                    ? new Node.Equal(field.field().ordinal(), canonical)
                    : new Node.NotEqual(field.field().ordinal(), canonical));
        }
        throw denied();
    }

    private static Field field(Expression.FieldReference reference, Layout layout) {
        if (!reference.hasRootReference() || !reference.hasDirectReference()
                || !reference.getDirectReference().hasStructField()) throw denied();
        var struct = reference.getDirectReference().getStructField();
        if (struct.hasChild()) throw denied();
        var field = layout.byOrdinal().get(struct.getField());
        if (field == null) throw denied();
        return field;
    }

    private static ConstValue literal(Expression.Literal literal) {
        if (!literal.getUnknownFields().asMap().isEmpty() || literal.getTypeVariationReference() != 0) throw denied();
        if (literal.hasBoolean()) return new ConstValue(Kind.BOOLEAN, Boolean.toString(literal.getBoolean()), null);
        if (literal.hasI32()) return new ConstValue(Kind.INTEGER, Integer.toString(literal.getI32()), null);
        if (literal.hasI64()) return new ConstValue(Kind.LONG, Long.toString(literal.getI64()), null);
        if (literal.hasString()) {
            var value = literal.getString();
            if (value.indexOf('\0') >= 0) throw denied();
            return new ConstValue(Kind.STRING, value, null);
        }
        if (literal.hasDate()) return new ConstValue(Kind.DATE, Integer.toString(literal.getDate()), null);
        throw denied();
    }

    private static String convert(MaterializationGroupedMembership.Scalar scalar, ConstValue value) {
        var hint = value.castHint();
        if (hint != null && hint != scalar) throw denied();
        if (hint != null && value.kind() == Kind.STRING) {
            var text = value.canonical();
            if (!scalar.requireCanonical(text)) throw denied();
            return text;
        }
        return switch (scalar) {
            case BOOLEAN -> {
                if (value.kind() != Kind.BOOLEAN) throw denied();
                yield value.canonical();
            }
            case INTEGER -> {
                if (value.kind() == Kind.INTEGER) yield value.canonical();
                if (value.kind() == Kind.LONG) {
                    try {
                        yield Integer.toString(Integer.parseInt(value.canonical()));
                    } catch (NumberFormatException invalid) {
                        throw denied();
                    }
                }
                throw denied();
            }
            case LONG -> {
                if (value.kind() == Kind.LONG) yield value.canonical();
                if (value.kind() == Kind.INTEGER) yield Long.toString(Long.parseLong(value.canonical()));
                throw denied();
            }
            case STRING -> {
                if (value.kind() != Kind.STRING || !scalar.requireCanonical(value.canonical())) throw denied();
                yield value.canonical();
            }
            case DATE -> {
                String text;
                if (value.kind() == Kind.DATE) {
                    try {
                        text = LocalDate.ofEpochDay(Long.parseLong(value.canonical())).toString();
                    } catch (DateTimeException | NumberFormatException invalid) {
                        throw denied();
                    }
                } else {
                    throw denied();
                }
                if (!scalar.requireCanonical(text)) throw denied();
                yield text;
            }
        };
    }

    private static MaterializationGroupedMembership.Scalar scalar(Type type) {
        if (!type.getUnknownFields().asMap().isEmpty()) throw denied();
        if (type.hasBool() && type.getBool().getTypeVariationReference() == 0) {
            return MaterializationGroupedMembership.Scalar.BOOLEAN;
        }
        if (type.hasI32() && type.getI32().getTypeVariationReference() == 0) {
            return MaterializationGroupedMembership.Scalar.INTEGER;
        }
        if (type.hasI64() && type.getI64().getTypeVariationReference() == 0) {
            return MaterializationGroupedMembership.Scalar.LONG;
        }
        if (type.hasString() && type.getString().getTypeVariationReference() == 0) {
            return MaterializationGroupedMembership.Scalar.STRING;
        }
        if (type.hasDate() && type.getDate().getTypeVariationReference() == 0) {
            return MaterializationGroupedMembership.Scalar.DATE;
        }
        throw denied();
    }

    private static Map<Integer, String> functions(Plan plan) {
        if (plan.getExtensionUrnsCount() == 0 || plan.getExtensionUrnsCount() > 2
                || plan.getExtensionsCount() == 0 || plan.getExtensionsCount() > 32) {
            throw denied();
        }
        var urns = new HashMap<Integer, String>();
        for (var urn : plan.getExtensionUrnsList()) {
            if (!urn.getUnknownFields().asMap().isEmpty()
                    || !Set.of(COMPARISON, BOOLEAN).contains(urn.getUrn())
                    || urns.put(urn.getExtensionUrnAnchor(), urn.getUrn()) != null) {
                throw denied();
            }
        }
        var functions = new HashMap<Integer, String>();
        for (var extension : plan.getExtensionsList()) {
            if (!extension.hasExtensionFunction() || !extension.getUnknownFields().asMap().isEmpty()) throw denied();
            var function = extension.getExtensionFunction();
            if (!function.getUnknownFields().asMap().isEmpty()) throw denied();
            var full = function.getName();
            int split = full.indexOf(':');
            var name = split < 0 ? full : full.substring(0, split);
            var signature = split < 0 ? "" : full.substring(split + 1);
            var urn = urns.get(function.getExtensionUrnReference());
            boolean allowed = switch (name) {
                case "equal", "not_equal" -> COMPARISON.equals(urn);
                case "is_null", "is_not_null" -> COMPARISON.equals(urn);
                case "and", "or", "not" -> BOOLEAN.equals(urn);
                default -> false;
            };
            if (!allowed || (!signature.isEmpty() && !SIGNATURE.matcher(signature).matches())
                    || functions.put(function.getFunctionAnchor(), name) != null) {
                throw denied();
            }
        }
        return Map.copyOf(functions);
    }

    private static boolean validBool(Type type) {
        return type.getUnknownFields().asMap().isEmpty() && type.hasBool()
                && type.getBool().getUnknownFields().asMap().isEmpty()
                && type.getBool().getTypeVariationReference() == 0
                && (type.getBool().getNullability() == Type.Nullability.NULLABILITY_REQUIRED
                    || type.getBool().getNullability() == Type.Nullability.NULLABILITY_NULLABLE);
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Changed original materialization affected-key predicates");
    }
}
