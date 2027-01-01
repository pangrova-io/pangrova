package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.substrait.proto.Expression;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** One actual ordered fixed-key MERGE, with one literal source and one qualified target at a single native version. */
public final class PaimonOrderedMergePlan {
    private static final String ACTION = "__pangrova_mutation_action";
    private static final String CMP = "extension:io.substrait:functions_comparison";
    private static final String BOOL = "extension:io.substrait:functions_boolean";
    private static final Set<String> COMPARISONS = Set.of("equal:", "not_equal:", "is_distinct_from:", "is_null:",
            "is_not_null:", "lt:", "lte:", "gt:", "gte:");
    private static final Set<String> BOOLEAN = Set.of("and:", "or:", "not:");
    private static final Set<String> PLAN_FIELDS = Set.of("version","minor_number","major_number","patch_number","producer",
            "extension_urns","extension_urn_anchor","urn","extensions","extension_function","extension_urn_reference",
            "function_anchor","name","relations","root","names","execution_behavior","variable_eval_mode","input",
            "project","sort","sorts","expr","direction","common","direct","emit","output_mapping","set","op","inputs",
            "filter","condition","join","left","right","type","expression","read","base_schema","struct","types",
            "nullability","named_table","virtual_table","expressions","fields","literal","i64","i32","i16","i8",
            "bool","boolean","cast","failure_behavior","selection","direct_reference","struct_field","field","root_reference",
            "if_then","ifs","if","then","else","scalar_function","function_reference","arguments","value","output_type");

    private PaimonOrderedMergePlan() { }

    /** Return the real number of named native scans; it is not a physical split count or a new authority. */
    public static int require(ByteString bytes,String source,List<String> columns) {
        if (bytes.isEmpty() || bytes.size() > 65536 || columns.isEmpty() || columns.size() > 64
                || new HashSet<>(columns).size() != columns.size() || columns.contains(ACTION)
                || source.split("\\.",-1).length != 3) throw denied();
        var plan = ManagedReadPlan.parse(bytes);
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()
                || plan.getExtensionsCount() > 16 || plan.getExtensionUrnsCount() > 2) throw denied();
        var functions = new HashMap<Integer,String>();
        var urns = new HashMap<Integer,String>();
        for (var urn : plan.getExtensionUrnsList()) {
            if (!Set.of(CMP,BOOL).contains(urn.getUrn()) || urns.put(urn.getExtensionUrnAnchor(),urn.getUrn()) != null) throw denied();
        }
        for (var extension : plan.getExtensionsList()) {
            var function = extension.getExtensionFunction();
            String family = urns.get(function.getExtensionUrnReference());
            if (!extension.hasExtensionFunction() || !(CMP.equals(family) && COMPARISONS.contains(function.getName())
                    || BOOL.equals(family) && BOOLEAN.contains(function.getName()))
                    || functions.put(function.getFunctionAnchor(),function.getName()) != null) throw denied();
        }
        var root = plan.getRelations(0).getRoot();
        if (root.getNamesCount() != columns.size()+1 || !root.getNamesList().subList(0,columns.size()).equals(columns)
                || !root.getNames(columns.size()).equals(ACTION) || !root.getInput().hasProject()) throw denied();
        var sortInput = root.getInput().getProject().getInput();
        if (!sortInput.hasSort()) throw denied();
        var sort = sortInput.getSort();
        if (!sort.getInput().hasProject() || sort.getSortsCount() < 2 || sort.getSortsCount() > columns.size()+1) throw denied();
        var keys = new HashSet<Integer>();
        for (int i = 0; i < sort.getSortsCount(); i++) {
            var order = sort.getSorts(i);
            var e = order.getExpr();
            var field = e.getSelection().getDirectReference().getStructField();
            if (!e.hasSelection() || !e.getSelection().hasRootReference()
                    || !e.getSelection().getDirectReference().hasStructField() || field.hasChild()
                    || !order.getDirection().name().equals("SORT_DIRECTION_ASC_NULLS_LAST")
                    || !keys.add(field.getField()) || (i == 0 ? field.getField() != columns.size()+1
                    : field.getField() < 0 || field.getField() >= columns.size())) throw denied();
        }
        var shape = new Shape(source,columns,functions);
        shape.inspect(plan,0);
        shape.relation(root.getInput(),0);
        if (!shape.used.equals(functions.keySet()) || shape.named < 1 || shape.named > 3
                || shape.named != shape.values || shape.joins != shape.named
                || shape.sorts != 1 || shape.unions != (shape.named == 1 ? 0 : 1)) throw denied();
        return shape.named;
    }

    /** The SDK declaration, not an SQL alias, identifies the exact global tie-break keys. */
    public static void requireKeys(ByteString bytes,String source,List<String> keys) {
        var plan=ManagedReadPlan.parse(bytes);
        if (plan.getRelationsCount()!=1 || !plan.getRelations(0).hasRoot()) throw denied();
        var root=plan.getRelations(0).getRoot();
        if (root.getNamesCount()<2 || keys.isEmpty()) throw denied();
        var data=root.getNamesList().subList(0,root.getNamesCount()-1);
        require(bytes,source,data);
        var sorts=root.getInput().getProject().getInput().getSort().getSortsList();
        if (sorts.size()!=keys.size()+1) throw denied();
        for (int i=0;i<keys.size();i++) {
            int field=sorts.get(i+1).getExpr().getSelection().getDirectReference().getStructField().getField();
            if (!data.get(field).equals(keys.get(i))) throw denied();
        }
    }

    private static final class Shape {
        private final String source;
        private final List<String> columns;
        private final Map<Integer,String> functions;
        private final Set<Integer> used = new HashSet<>();
        private int named,values,joins,sorts,unions,nodes;
        private NamedStruct declaration;
        private ReadRel literal;

        Shape(String source,List<String> columns,Map<Integer,String> functions) {
            this.source=source;this.columns=columns;this.functions=functions;
        }

        void inspect(Message message,int depth) {
            if (depth > 64 || ++nodes > 8192 || !message.getUnknownFields().asMap().isEmpty()) throw denied();
            if (message instanceof Expression expression && expression.hasScalarFunction()) {
                var f = expression.getScalarFunction();
                if (!functions.containsKey(f.getFunctionReference()) || !f.hasOutputType() || !f.getOutputType().hasBool()
                        || f.getArgumentsCount() < 1 || f.getArgumentsCount() > 2) throw denied();
                used.add(f.getFunctionReference());
            }
            for (var e : message.getAllFields().entrySet()) {
                if (!PLAN_FIELDS.contains(e.getKey().getName())) throw denied();
                if (e.getValue() instanceof Message child) inspect(child,depth+1);
                else if (e.getValue() instanceof List<?> list) {
                    if (list.size() > 256) throw denied();
                    for (var x : list) if (x instanceof Message child) inspect(child,depth+1);
                }
            }
        }

        void relation(Rel rel,int depth) {
            if (depth > 16) throw denied();
            if (rel.hasProject()) relation(rel.getProject().getInput(),depth+1);
            else if (rel.hasFilter()) relation(rel.getFilter().getInput(),depth+1);
            else if (rel.hasSort()) {sorts++;relation(rel.getSort().getInput(),depth+1);}
            else if (rel.hasSet()) {
                var set = rel.getSet();
                if (!set.getOp().name().equals("SET_OP_UNION_ALL") || set.getInputsCount() < 2 || set.getInputsCount() > 3) throw denied();
                unions++;
                for (var input : set.getInputsList()) relation(input,depth+1);
            } else if (rel.hasJoin()) {
                var join = rel.getJoin();
                if (!Set.of("JOIN_TYPE_LEFT_SINGLE","JOIN_TYPE_LEFT_ANTI").contains(join.getType().name())
                        || !join.hasExpression()) throw denied();
                joins++;
                relation(join.getLeft(),depth+1);relation(join.getRight(),depth+1);
            } else if (rel.hasRead()) {
                var read = rel.getRead();
                if (read.hasNamedTable()) {
                    ManagedReadPlan.requireNamedTable(read,source);
                    if (!read.getBaseSchema().getNamesList().equals(columns) || read.getCommon().hasEmit()
                            || read.getBaseSchema().getStruct().getTypesCount() != columns.size()
                            || declaration != null && !declaration.equals(read.getBaseSchema())) throw denied();
                    declaration = read.getBaseSchema();named++;
                } else if (read.hasVirtualTable()) {
                    var table = read.getVirtualTable();
                    int width = read.getBaseSchema().getStruct().getTypesCount();
                    if (width == 0 || width > 64 || table.getExpressionsCount() < 1 || table.getExpressionsCount() > 128
                            || table.getValuesCount()!=0 || literal != null && !literal.equals(read)) throw denied();
                    for (var row : table.getExpressionsList()) {
                        if (row.getFieldsCount()!=width) throw denied();
                        for (var f:row.getFieldsList()) {
                            var v=f.getLiteral();
                            if (!f.hasLiteral() || !(v.hasI64() || v.hasI32() || v.hasI16() || v.hasI8())) throw denied();
                        }
                    }
                    literal=read;values++;
                } else throw denied();
            } else throw denied();
        }
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one bounded, fully qualified fixed-key ordered MERGE input");
    }
}
