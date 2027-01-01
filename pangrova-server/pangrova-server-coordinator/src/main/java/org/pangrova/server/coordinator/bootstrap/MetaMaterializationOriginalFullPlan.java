package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.expression.BinaryExpression;
import org.pangrova.protocol.catalog.MaterializationFullPlan;
import org.pangrova.protocol.catalog.MaterializationFullPlan.Comparison;
import org.pangrova.protocol.catalog.MaterializationFullPlan.ComparisonOp;
import org.pangrova.protocol.catalog.MaterializationFullPlan.Expected;
import org.pangrova.protocol.catalog.MaterializationFullPlan.Predicate;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;

/** The actual verified business SQL, prepared for this one frozen query owner,
 * is compared to the eventual executable task; never to a fresh SQL string. */
record MetaMaterializationOriginalFullPlan(Intent intent,ConnectorTableMetadata original,Expected expected) {
    MetaMaterializationOriginalFullPlan {
        if(!(intent.operation() instanceof Refresh)||intent.dependency().isPresent()||intent.interval().isPresent()
                ||intent.sources().size()!=1||intent.sources().get(0).logical())throw denied();
    }

    static Expected expected(Query query,ConnectorTableMetadata original,List<String> projection,
            java.util.Optional<MetaMaterializationProjection.Grouped> grouped){
        // The owning session already bound the actual FROM and checked
        // original ACL/typed field IDs via MetaMaterializationProjection.
        if(query.from().size()!=1)throw denied();
        var table=query.from().get(0).name().parts();
        var condition=query.where().map(predicate->predicate(predicate,table,original,0));
        if(grouped.isPresent()){
            var exact=grouped.get();
            if(!exact.output().equals(projection))throw denied();
            var typed=new java.util.HashMap<String,PangrovaType>();
            for(var column:original.typedColumns())typed.put(column.name(),column.type());
            for(var column:exact.columns()){
                if(column.kind()==MaterializationFullPlan.AggregateKind.GROUP){
                    if(!column.name().equals(column.sourceColumn())
                            ||typed.get(column.sourceColumn())!=column.type())throw denied();
                }else if(column.kind()==MaterializationFullPlan.AggregateKind.COUNT_STAR){
                    if(column.type()!=PangrovaType.BIGINT)throw denied();
                }else if(column.kind()==MaterializationFullPlan.AggregateKind.COUNT
                        ||column.kind()==MaterializationFullPlan.AggregateKind.SUM){
                    if(typed.get(column.sourceColumn())!=PangrovaType.BIGINT||column.type()!=PangrovaType.BIGINT)throw denied();
                }else if(typed.get(column.sourceColumn())!=column.type())throw denied();
            }
            return new Expected(projection,condition,java.util.Optional.of(exact.full()));
        }
        if(!original.columns().containsAll(projection))throw denied();
        return new Expected(projection,condition);
    }

    void require(Intent selected,TaskRequest task){
        if(!selected.equals(intent)||!intent.owner().anchor().executionId().equals(task.getAttempt().getQueryOrJobId())
                ||!intent.scope().tenant().equals(task.getSecurity().getTenantId())
                ||!intent.scope().principal().equals(task.getSecurity().getPrincipal()))throw denied();
        var source=intent.sources().get(0).name();
        String name=String.join(".",source.catalog(),source.schema(),source.table());
        if (task.getSplitsCount() == 0
                ? !name.equals(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.source(task))
                : task.getSplitsList().stream().anyMatch(split -> !name.equals(split.getSourceId()))) throw denied();
        MaterializationFullPlan.inspect(task).require(original,expected);
    }

    private static Predicate predicate(Expression expression,List<String> table,ConnectorTableMetadata original,int depth){
        if(depth>=8||!(expression instanceof BinaryExpression binary))throw denied();
        if(binary.operator().name().equals("AND")||binary.operator().name().equals("OR")){
            return MaterializationFullPlan.group(binary.operator().name().equals("AND")
                    ?MaterializationFullPlan.BooleanOp.AND:MaterializationFullPlan.BooleanOp.OR,
                    List.of(predicate(binary.left(),table,original,depth+1),predicate(binary.right(),table,original,depth+1)));
        }
        var op=switch(binary.operator()){
            case EQUAL->ComparisonOp.EQUAL;case NOT_EQUAL->ComparisonOp.NOT_EQUAL;
            case LESS_THAN->ComparisonOp.LT;case LESS_THAN_OR_EQUAL->ComparisonOp.LTE;
            case GREATER_THAN->ComparisonOp.GT;case GREATER_THAN_OR_EQUAL->ComparisonOp.GTE;
            default->throw denied();
        };
        boolean reverse=!(binary.left() instanceof Identifier);
        if(!((reverse?binary.right():binary.left()) instanceof Identifier id)
                ||!((reverse?binary.left():binary.right()) instanceof Literal literal)
                ||!(literal.value() instanceof LiteralValue.IntegerValue number))throw denied();
        var parts=id.parts();int qualifier=parts.size()-1;
        if(qualifier<0||qualifier>table.size()||!parts.subList(0,qualifier).equals(table.subList(table.size()-qualifier,table.size())))throw denied();
        String field=parts.get(qualifier);
        if(original.typedColumns().stream().noneMatch(column->column.name().equals(field)&&column.type()==PangrovaType.BIGINT))throw denied();
        return new Comparison(field,reverse?op.reverse():op,number.value());
    }
    private static SecurityException denied(){return new SecurityException("Changed original materialization definition projection/predicate");}
}
