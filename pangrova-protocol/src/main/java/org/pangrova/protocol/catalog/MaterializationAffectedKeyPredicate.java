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
    private static final String AGGREGATE = "extension:io.substrait:functions_aggregate_generic";
    private static final Set<String> AGGREGATES = Set.of("count", "sum0", "min", "max");
    private static final Pattern SIGNATURE = Pattern.compile("[a-z0-9]+(_[a-z0-9]+)*");
    private static final int MAX_KEYS = 16_384;
    private static final int MAX_EXPRESSION_BYTES = 256 * 1024;
    private static final int MAX_DEPTH = 64;

    private MaterializationAffectedKeyPredicate() {}

    /** Verify both interval predicates against the exact signed membership. */
    public static void require(ChangeSetMode mode, Plan plan, Expression baseCondition, Expression targetCondition,
            io.substrait.proto.NamedStruct schema, MaterializationGroupedMembership grouped) {
        require(mode, plan, baseCondition, targetCondition, schema, schema, grouped);
    }

    /** Base and target filters operate before/after aggregation on their own schemas. */
    public static void require(ChangeSetMode mode, Plan plan, Expression baseCondition, Expression targetCondition,
            io.substrait.proto.NamedStruct baseSchema, io.substrait.proto.NamedStruct targetSchema,
            MaterializationGroupedMembership grouped) {
        if (mode != ChangeSetMode.AFFECTED_KEY && mode != ChangeSetMode.CDC) throw denied();
        if (grouped == null || grouped.fields().isEmpty()
                || grouped.keys().size() > MAX_KEYS || baseCondition == null || targetCondition == null
                || baseCondition.getSerializedSize() > MAX_EXPRESSION_BYTES
                || targetCondition.getSerializedSize() > MAX_EXPRESSION_BYTES
                || !plan.getUnknownFields().asMap().isEmpty() || plan.hasAdvancedExtensions()
                || !validSchema(baseSchema) || !validSchema(targetSchema)) {
            throw denied();
        }
        var functions = functions(plan);
        var baseLayout = layout(baseSchema, grouped);
        var targetLayout = layout(targetSchema, grouped);
        var used = new HashSet<Integer>();
        var expectedTarget = expectedTarget(targetLayout, grouped);
        var parsedTarget = node(targetCondition, functions, targetLayout, used, 0);
        var expectedBase = negation(expectedTarget(baseLayout, grouped));
        var parsedBase = node(baseCondition, functions, baseLayout, used, 0);
        var measures = referencedFunctions(plan, true);
        var referenced = referencedFunctions(plan, false);
        if (!java.util.Collections.disjoint(used, measures)) throw denied();
        var all = new HashSet<Integer>(used);
        all.addAll(referenced);
        if (!all.equals(functions.keySet())) throw denied();
        if (!equivalent(expectedTarget, parsedTarget, targetLayout)
                || !equivalent(expectedBase, parsedBase, baseLayout)) {
            throw denied();
        }
    }

    private static boolean validSchema(io.substrait.proto.NamedStruct schema) {
        return schema != null && schema.getUnknownFields().asMap().isEmpty()
                && schema.getNamesCount() > 0
                && schema.getNamesCount() == schema.getStruct().getTypesCount()
                && schema.getStruct().getUnknownFields().asMap().isEmpty();
    }

    /** Function anchors actually referenced by plan relations; optionally measures only. */
    private static Set<Integer> referencedFunctions(Plan plan, boolean measuresOnly) {
        var anchors = new HashSet<Integer>();
        for (var relation : plan.getRelationsList()) {
            if (relation.hasRoot()) collectReferences(relation.getRoot().getInput(), anchors, measuresOnly, 0);
        }
        return anchors;
    }

    private static void collectReferences(io.substrait.proto.Rel rel, Set<Integer> anchors,
            boolean measuresOnly, int depth) {
        if (depth > 8) throw denied();
        if (rel.getUnknownFields().asMap().isEmpty() == false) throw denied();
        if (rel.hasAggregate()) {
            var aggregate = rel.getAggregate();
            for (var measure : aggregate.getMeasuresList()) {
                if (!measure.hasMeasure()) throw denied();
                int anchor = measure.getMeasure().getFunctionReference();
                anchors.add(anchor);
                if (!measuresOnly) {
                    for (var argument : measure.getMeasure().getArgumentsList()) {
                        if (argument.hasValue()) collectExpression(argument.getValue(), anchors, 0);
                    }
                }
            }
            collectReferences(aggregate.getInput(), anchors, measuresOnly, depth + 1);
            if (!measuresOnly) {
                for (var expression : aggregate.getGroupingExpressionsList()) {
                    collectExpression(expression, anchors, 0);
                }
            }
            return;
        }
        if (rel.hasProject()) {
            collectReferences(rel.getProject().getInput(), anchors, measuresOnly, depth + 1);
            if (!measuresOnly) {
                for (var expression : rel.getProject().getExpressionsList()) {
                    collectExpression(expression, anchors, 0);
                }
            }
            return;
        }
        if (rel.hasFilter()) {
            collectReferences(rel.getFilter().getInput(), anchors, measuresOnly, depth + 1);
            if (!measuresOnly) collectExpression(rel.getFilter().getCondition(), anchors, 0);
            return;
        }
        if (rel.hasSet()) {
            for (var input : rel.getSet().getInputsList()) {
                collectReferences(input, anchors, measuresOnly, depth + 1);
            }
        }
    }

    private static void collectExpression(Expression expression, Set<Integer> anchors, int depth) {
        if (depth > 16 || expression.getUnknownFields().asMap().isEmpty() == false) throw denied();
        if (expression.hasScalarFunction()) {
            var call = expression.getScalarFunction();
            anchors.add(call.getFunctionReference());
            for (var argument : call.getArgumentsList()) {
                if (argument.hasValue()) collectExpression(argument.getValue(), anchors, depth + 1);
            }
        } else if (expression.hasCast()) {
            collectExpression(expression.getCast().getInput(), anchors, depth + 1);
        } else if (expression.hasIfThen()) {
            var condition = expression.getIfThen();
            for (var clause : condition.getIfsList()) {
                if (clause.hasIf()) collectExpression(clause.getIf(), anchors, depth + 1);
                if (clause.hasThen()) collectExpression(clause.getThen(), anchors, depth + 1);
            }
            if (condition.hasElse()) collectExpression(condition.getElse(), anchors, depth + 1);
        } else if (!expression.hasSelection() && !expression.hasLiteral()) {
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
        if (grouped.keys().isEmpty()) {
            int field = layout.fields().get(0).ordinal();
            return Node.and(List.of(new Node.NullField(field), new Node.NotNullField(field)));
        }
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
            // Empty membership uses a comparison of opposite, total null
            // tests on the same signed key. No arbitrary Boolean operand or
            // comparison across fields can establish this proof.
            if (left instanceof BoolValue a && right instanceof BoolValue b
                    && (a.node() instanceof Node.NullField || a.node() instanceof Node.NotNullField)
                    && negation(a.node()).equals(b.node())) {
                var pair = List.of(a.node(), b.node());
                return new BoolValue(name.equals("equal") ? Node.and(pair) : Node.or(pair));
            }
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
        if (plan.getExtensionUrnsCount() == 0 || plan.getExtensionUrnsCount() > 3
                || plan.getExtensionsCount() == 0 || plan.getExtensionsCount() > 64) {
            throw denied();
        }
        var urns = new HashMap<Integer, String>();
        for (var urn : plan.getExtensionUrnsList()) {
            if (!urn.getUnknownFields().asMap().isEmpty()
                    || !Set.of(COMPARISON, BOOLEAN, AGGREGATE).contains(urn.getUrn())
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
                case "count", "sum0", "min", "max" -> AGGREGATE.equals(urn);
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

    private static boolean equivalent(Node expected, Node parsed, Layout layout) {
        var literals = new HashMap<Integer, java.util.TreeSet<String>>();
        collect(expected, literals);
        collect(parsed, literals);
        var mdd = new Mdd(layout, literals);
        return mdd.accepted(expected) == mdd.accepted(parsed);
    }

    private static void collect(Node node, Map<Integer, java.util.TreeSet<String>> literals) {
        if (node instanceof Node.Equal value) {
            literals.computeIfAbsent(value.ordinal(), key -> new java.util.TreeSet<>()).add(value.value());
        } else if (node instanceof Node.NotEqual value) {
            literals.computeIfAbsent(value.ordinal(), key -> new java.util.TreeSet<>()).add(value.value());
        } else if (node instanceof Node.And value) {
            for (var operand : value.operands()) collect(operand, literals);
        } else if (node instanceof Node.Or value) {
            for (var operand : value.operands()) collect(operand, literals);
        } else if (!(node instanceof Node.NullField) && !(node instanceof Node.NotNullField)) {
            throw denied();
        }
    }

    /** Reduced multi-valued decision diagram with SQL three-valued leaves. */
    private static final class Mdd {
        private static final int T = 0, F = 1, U = 2, MAX_NODES = 500_000;
        private final Map<Integer, Integer> variables = new HashMap<>();
        private final Map<Integer, List<String>> literals = new HashMap<>();
        private final Map<Key, Integer> unique = new HashMap<>();
        private final List<Key> nodes = new ArrayList<>();
        private final Map<Long, Integer> memo = new HashMap<>();

        private record Key(int var, int defaultChild, List<Integer> deviations) {}

        Mdd(Layout layout, Map<Integer, java.util.TreeSet<String>> source) {
            for (int index = 0; index < layout.fields().size(); index++) {
                int ordinal = layout.fields().get(index).ordinal();
                if (variables.put(ordinal, index) != null) throw denied();
                literals.put(index, List.copyOf(source.getOrDefault(ordinal, new java.util.TreeSet<>())));
            }
            for (int ordinal : source.keySet()) if (!variables.containsKey(ordinal)) throw denied();
        }

        int accepted(Node node) {
            return accepted(fromNode(node, 0), new HashMap<>());
        }

        private int accepted(int id, Map<Integer, Integer> cache) {
            if (id == T) return T;
            if (id == F || id == U) return F;
            var done = cache.get(id);
            if (done != null) return done;
            var key = nodes.get(id - 3);
            var deviations = new ArrayList<Integer>();
            int def = accepted(key.defaultChild(), cache);
            for (int index = 0; index < key.deviations().size(); index += 2) {
                int cls = key.deviations().get(index);
                int child = accepted(key.deviations().get(index + 1), cache);
                if (child != def) { deviations.add(cls); deviations.add(child); }
            }
            int result = mk(key.var(), def, deviations);
            cache.put(id, result);
            return result;
        }

        private int fromNode(Node node, int depth) {
            if (depth > MAX_DEPTH) throw denied();
            if (node instanceof Node.NullField value) return atomIsNull(value.ordinal(), true);
            if (node instanceof Node.NotNullField value) return atomIsNull(value.ordinal(), false);
            if (node instanceof Node.Equal value) return atomComparison(value.ordinal(), value.value(), false);
            if (node instanceof Node.NotEqual value) return atomComparison(value.ordinal(), value.value(), true);
            if (node instanceof Node.And value) return fold(value.operands(), true, depth + 1);
            if (node instanceof Node.Or value) return fold(value.operands(), false, depth + 1);
            throw denied();
        }

        private int fold(List<Node> operands, boolean and, int depth) {
            int result = and ? T : F;
            for (var operand : operands) {
                int next = fromNode(operand, depth + 1);
                result = apply(and ? 1 : 2, result, next);
            }
            return result;
        }

        private int atomIsNull(int ordinal, boolean isNull) {
            int var = variable(ordinal);
            int cls = nullClass(var);
            int deviation = isNull ? T : F;
            int def = isNull ? F : T;
            return mk(var, def, List.of(cls, deviation));
        }

        private int atomComparison(int ordinal, String value, boolean notEqual) {
            int var = variable(ordinal);
            int classIndex = literals.get(var).indexOf(value);
            if (classIndex < 0) throw denied();
            int nullClass = nullClass(var);
            if (notEqual) return mk(var, T, List.of(classIndex, F, nullClass, U));
            return mk(var, F, List.of(classIndex, T, nullClass, U));
        }

        private int variable(int ordinal) {
            var var = variables.get(ordinal);
            if (var == null) throw denied();
            return var;
        }

        private int nullClass(int var) { return literals.get(var).size(); }

        private int apply(int operation, int left, int right) {
            if (left <= U && right <= U) return terminal(operation, left, right);
            long key = ((long) operation << 40) | ((long) left << 20) | right;
            var done = memo.get(key);
            if (done != null) return done;
            int leftVar = left <= U ? Integer.MAX_VALUE : nodes.get(left - 3).var();
            int rightVar = right <= U ? Integer.MAX_VALUE : nodes.get(right - 3).var();
            int var = Math.min(leftVar, rightVar);
            int leftDef = left <= U ? left : leftVar == var ? nodes.get(left - 3).defaultChild() : left;
            int rightDef = right <= U ? right : rightVar == var ? nodes.get(right - 3).defaultChild() : right;
            int def = apply(operation, leftDef, rightDef);
            var candidates = new java.util.TreeSet<Integer>();
            if (leftVar == var) {
                var deviations = nodes.get(left - 3).deviations();
                for (int i = 0; i < deviations.size(); i += 2) candidates.add(deviations.get(i));
            }
            if (rightVar == var) {
                var deviations = nodes.get(right - 3).deviations();
                for (int i = 0; i < deviations.size(); i += 2) candidates.add(deviations.get(i));
            }
            var deviations = new ArrayList<Integer>();
            for (int cls : candidates) {
                int leftChild = left <= U ? left : childAt(left, var, cls);
                int rightChild = right <= U ? right : childAt(right, var, cls);
                int child = apply(operation, leftChild, rightChild);
                if (child != def) { deviations.add(cls); deviations.add(child); }
            }
            int result = mk(var, def, deviations);
            memo.put(key, result);
            return result;
        }

        private int childAt(int id, int var, int cls) {
            var key = nodes.get(id - 3);
            if (key.var() != var) return id;
            var deviations = key.deviations();
            for (int i = 0; i < deviations.size(); i += 2) {
                if (deviations.get(i) == cls) return deviations.get(i + 1);
            }
            return key.defaultChild();
        }

        private static int terminal(int operation, int left, int right) {
            if (operation == 1) {
                if (left == F || right == F) return F;
                if (left == T && right == T) return T;
                return U;
            }
            if (left == T || right == T) return T;
            if (left == F && right == F) return F;
            return U;
        }

        private int mk(int var, int defaultChild, List<Integer> deviations) {
            var normalized = new ArrayList<Integer>();
            for (int index = 0; index < deviations.size(); index += 2) {
                int cls = deviations.get(index);
                int child = deviations.get(index + 1);
                if (child != defaultChild) { normalized.add(cls); normalized.add(child); }
            }
            if (normalized.isEmpty()) return defaultChild;
            // Canonical sorted deviations (candidate sets are already sorted, but
            // accept any order from recursive constructions).
            var pairs = new ArrayList<int[]>();
            for (int index = 0; index < normalized.size(); index += 2) {
                pairs.add(new int[]{normalized.get(index), normalized.get(index + 1)});
            }
            pairs.sort(java.util.Comparator.comparingInt(pair -> pair[0]));
            var flat = new ArrayList<Integer>(pairs.size() * 2);
            for (var pair : pairs) { flat.add(pair[0]); flat.add(pair[1]); }
            var key = new Key(var, defaultChild, List.copyOf(flat));
            var existing = unique.get(key);
            if (existing != null) return existing;
            if (nodes.size() >= MAX_NODES) throw denied();
            int id = nodes.size() + 3;
            nodes.add(key);
            unique.put(key, id);
            return id;
        }
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Changed original materialization affected-key predicates");
    }
}
