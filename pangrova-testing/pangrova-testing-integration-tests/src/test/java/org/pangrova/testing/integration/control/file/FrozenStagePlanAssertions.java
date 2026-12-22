package org.pangrova.testing.integration.control.file;

import io.substrait.proto.Plan;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.pangrova.coordinator.file.importing.FrozenStageNativeInput;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.DdlTypeMapper;
import org.pangrova.planner.type.ConnectorColumnTypeMapper;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Check the real frozen SQL through the connector FILE type and canonical planner boundary. */
final class FrozenStagePlanAssertions {
    private FrozenStagePlanAssertions() {}

    static void requireOneFileStage(FrozenStageNativeInput.Prepared original) throws Exception {
        var target = original.binding();
        var root = CalciteSchema.createRootSchema(false);
        var column = DdlTypeMapper.typedColumn(target.fileColumn(), DataTypeSpec.FileType.MANAGED);
        root.plus().add(target.catalogName(), new AbstractSchema())
                .add(target.schemaName(), new AbstractSchema())
                .add(target.tableName(), new AbstractTable() {
                    @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                        return ConnectorColumnTypeMapper.rowType(List.of(column), factory);
                    }
                });
        var planned = new PangrovaPlanner(root, List.of("")).plan(original.rows().sql());
        assertThat(planned.plan()).isInstanceOf(TableModify.class);
        var input = ((TableModify) planned.plan()).getInput();
        var graph = planned.toPlannedQuery().fragmentForCluster(8);
        assertThat(graph.stages()).singleElement().satisfies(stage -> assertThat(stage.parallelism()).isOne());

        var fields = input.getRowType().getFieldList().get(0).getType().getFieldList();
        assertThat(fields).hasSize(5);
        assertThat(fields.get(2).getType().getSqlTypeName()).isEqualTo(SqlTypeName.BIGINT);
        assertThat(fields.get(4).getType().getSqlTypeName()).isEqualTo(SqlTypeName.TIMESTAMP);
        assertThat(fields.get(4).getType().getPrecision()).isEqualTo(6);
        var compiler = new SqlCompiler();
        var wire = Plan.parseFrom(compiler.convertValidateAndSerialize(input, List.of(target.fileColumn())));
        assertThat(wire.getRelationsList()).singleElement().satisfies(relation ->
                assertThat(relation.getRoot().getNamesList()).containsExactly(target.fileColumn(),
                        "uri", "mime_type", "size", "checksum", "created_at"));
    }
}
