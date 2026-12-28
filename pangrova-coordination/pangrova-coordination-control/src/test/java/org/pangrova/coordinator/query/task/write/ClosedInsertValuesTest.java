package org.pangrova.coordinator.query.task.write;

import com.google.protobuf.ByteString;
import io.substrait.proto.Expression;
import io.substrait.proto.Plan;
import io.substrait.proto.Type;
import org.apache.calcite.jdbc.CalciteSchema;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.substrait.InsertLiteralRows;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.TaskReportEvidence;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.types.enums.PangrovaType;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ClosedInsertValuesTest {
    private static final ExecutionAnchor OWNER = new ExecutionAnchor("query", "node", "boot", 5,
            Instant.EPOCH, Instant.EPOCH.plusSeconds(60));
    private static final byte[] FRAGMENT = {1, 4, 9};

    @Test
    void decodesExactCompilerOutputAndJoinedNativeReceipt() {
        for (String values : List.of("(2)", "(9),(-712345)", "(7),(NULL),(-1)")) {
            var task = task(values);
            var state = state(task);
            state.observeQualityInput(task, finished(task));
            var rows = state.qualityRows(OWNER, List.of(FRAGMENT));
            assertThat(rows).as(values).hasSize(values.split(",").length);
            assertThat(rows.get(0).columnNames()).containsExactly("id");
            if (rows.size() == 2) assertThat(rows.get(1).getLong("id")).isEqualTo(-712345L);
            if (rows.size() == 3) assertThat(rows.get(1).getRaw("id")).isNull();
        }
    }

    @Test
    void bindsWinnerManifestAndOwnerAndNeverTreatsOneOfSeveralTasksAsAllRows() {
        var task = task("(2)");
        var state = state(task);
        state.observeQualityInput(task, finished(task));
        assertThatThrownBy(() -> state.qualityRows(new ExecutionAnchor("query", "node", "other", 5,
                Instant.EPOCH, Instant.EPOCH.plusSeconds(60)), List.of(FRAGMENT)))
                .isInstanceOf(IllegalArgumentException.class);
        var wrong = state(task, new byte[]{99});
        wrong.observeQualityInput(task, finished(task));
        assertThatThrownBy(() -> wrong.qualityRows(OWNER, wrong.fragments()))
                .isInstanceOf(IllegalArgumentException.class);
        var other = task.toBuilder();
        other.getSecurityBuilder().setTenantId("other");
        var foreign = state(task);
        foreign.observeQualityInput(other.build(), finished(task));
        assertThatThrownBy(() -> foreign.qualityRows(OWNER, List.of(FRAGMENT)))
                .isInstanceOf(IllegalArgumentException.class);
        state.observeQualityInput(other.build(), finished(task));
        assertThat(state.qualityRows(OWNER, List.of(FRAGMENT))).isEmpty();
        state.observeQualityInput(task, finished(task));
        assertThat(state.qualityRows(OWNER, List.of(FRAGMENT))).isEmpty();
    }

    @Test
    void ignoresSplitSourcesAndNarrowingCasts() throws Exception {
        var task = task("(2)");
        var unproven = task.toBuilder();
        unproven.addSplitsBuilder();
        var state = state(task);
        state.observeQualityInput(unproven.build(), finished(task));
        assertThat(state.qualityRows(OWNER, List.of(FRAGMENT))).isEmpty();

        var plan = Plan.parseFrom(task.getSubstraitPlan()).toBuilder();
        var root = plan.getRelationsBuilder(0).getRootBuilder();
        var input = root.getInput();
        var project = root.clearInput().getInputBuilder().getProjectBuilder().setInput(input);
        project.getCommonBuilder().getEmitBuilder().addOutputMapping(1);
        var cast = Expression.Cast.newBuilder().setInput(org.pangrova.protocol.substrait.SubstraitRelationLayout
                .rootFieldReference(0)).setType(Type.newBuilder().setI32(Type.I32.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_NULLABLE)));
        project.addExpressionsBuilder().setCast(cast);
        assertThat(InsertLiteralRows.decode(plan.build().toByteString(), List.of("id"))).isEmpty();
    }

    @Test
    void provesEveryLiteralBranchIncludingDuplicatesAndRejectsPartialSets() throws Exception {
        var task = task("(5),(-9)");
        var plan = Plan.parseFrom(task.getSubstraitPlan()).toBuilder();
        var root = plan.getRelationsBuilder(0).getRootBuilder();
        var input = root.getInput();
        var union = root.clearInput().getInputBuilder().getSetBuilder()
                .setOp(io.substrait.proto.SetRel.SetOp.SET_OP_UNION_ALL).addInputs(input).addInputs(input);
        var bytes = plan.build().toByteString();
        var issued = task.toBuilder().setSubstraitPlan(bytes)
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).build();
        var state = state(issued);
        state.observeQualityInput(issued, finished(issued));
        assertThat(state.qualityRows(OWNER, List.of(FRAGMENT))).extracting(row -> row.getLong("id"))
                .containsExactly(5L, -9L, 5L, -9L);
        union.setOp(io.substrait.proto.SetRel.SetOp.SET_OP_UNION_DISTINCT);
        assertThat(InsertLiteralRows.decode(plan.build().toByteString(), List.of("id"))).isEmpty();
        union.setOp(io.substrait.proto.SetRel.SetOp.SET_OP_UNION_ALL);
        union.addInputsBuilder().getReadBuilder().getNamedTableBuilder().addNames("external");
        assertThat(InsertLiteralRows.decode(plan.build().toByteString(), List.of("id"))).isEmpty();
    }

    @Test
    void appliesOneOutputLimitAcrossEveryProjectionAndBranch() throws Exception {
        var plan = Plan.parseFrom(task("(5)").getSubstraitPlan()).toBuilder();
        var root = plan.getRelationsBuilder(0).getRootBuilder();
        var input = root.getInput();
        var union = root.clearInput().getInputBuilder().getSetBuilder()
                .setOp(io.substrait.proto.SetRel.SetOp.SET_OP_UNION_ALL);
        var labels = java.util.stream.IntStream.range(0, 256).mapToObj(i -> "field" + i).toList();
        var projection = io.substrait.proto.ProjectRel.newBuilder().setInput(input);
        for (int i = 0; i < labels.size(); i++) {
            projection.getCommonBuilder().getEmitBuilder().addOutputMapping(0);
        }
        var branch = io.substrait.proto.Rel.newBuilder().setProject(projection).build();
        union.addInputs(branch).addInputs(branch);
        assertThat(InsertLiteralRows.decode(plan.build().toByteString(), labels)).hasSize(2);
        for (int i = 2; i < 256; i++) union.addInputs(branch);
        assertThat(InsertLiteralRows.decode(plan.build().toByteString(), labels)).isEmpty();
    }

    @Test
    void decodesOnlyInRangeSignedSmallIntegersWithTheDeclaredSchema() {
        var columns = List.of("small", "tiny");
        var data = smallIntegers(Short.MIN_VALUE, Byte.MAX_VALUE);
        var rows = InsertLiteralRows.decode(data, columns);
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getLong("small")).isEqualTo((long) Short.MIN_VALUE);
        assertThat(rows.get(0).getLong("tiny")).isEqualTo((long) Byte.MAX_VALUE);
        assertThat(rows.get(1).getLong("small")).isEqualTo((long) Short.MAX_VALUE);
        assertThat(rows.get(1).getLong("tiny")).isNull();
        for (var invalid : List.of(smallIntegers(Short.MIN_VALUE - 1, 0), smallIntegers(Short.MAX_VALUE + 1, 0),
                smallIntegers(0, Byte.MAX_VALUE + 1), smallIntegers(0, Byte.MIN_VALUE - 1))) {
            assertThatThrownBy(() -> InsertLiteralRows.decode(invalid, columns))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("signed width");
        }
    }

    private static ByteString smallIntegers(int small, int tiny) {
        var plan = Plan.newBuilder();
        var read = plan.addRelationsBuilder().getRootBuilder().getInputBuilder().getReadBuilder();
        var schema = read.getBaseSchemaBuilder().addNames("small").addNames("tiny").getStructBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        var i8 = Type.newBuilder().setI8(Type.I8.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        schema.addTypesBuilder().getI16Builder().setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        schema.addTypes(i8);
        var first = read.getVirtualTableBuilder().addExpressionsBuilder();
        first.addFieldsBuilder().getLiteralBuilder().setI16(small);
        first.addFieldsBuilder().getLiteralBuilder().setI8(tiny);
        var second = read.getVirtualTableBuilder().addExpressionsBuilder();
        second.addFieldsBuilder().getLiteralBuilder().setI16(Short.MAX_VALUE);
        second.addFieldsBuilder().getLiteralBuilder().setNull(i8);
        return plan.build().toByteString();
    }

    @Test
    void readsMixedScalarsWithoutRoundingOrReinterpretingDecimalBytes() {
        var columns = List.of("label", "enabled", "amount");
        var plan = Plan.newBuilder();
        var read = plan.addRelationsBuilder().getRootBuilder().getInputBuilder().getReadBuilder();
        var schema = read.getBaseSchemaBuilder().addAllNames(columns).getStructBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        schema.addTypesBuilder().getStringBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        schema.addTypesBuilder().getBoolBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        var price = schema.addTypesBuilder().getDecimalBuilder().setScale(2).setPrecision(5)
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        var row = read.getVirtualTableBuilder().addExpressionsBuilder();
        row.addFieldsBuilder().getLiteralBuilder().setString("Café");
        row.addFieldsBuilder().getLiteralBuilder().setBoolean(false);
        var decimal = row.addFieldsBuilder().getLiteralBuilder().getDecimalBuilder().setScale(2).setPrecision(5);
        byte[] bytes = new byte[16];
        java.util.Arrays.fill(bytes, (byte) -1);
        bytes[0] = (byte) -2;
        decimal.setValue(ByteString.copyFrom(bytes));
        var decoded = InsertLiteralRows.decode(plan.build().toByteString(), columns);
        assertThat(decoded).hasSize(1);
        assertThat(decoded.get(0).getString("label")).isEqualTo("Café");
        assertThat(decoded.get(0).getBoolean("enabled")).isFalse();
        assertThat(decoded.get(0).getDecimal("amount")).isEqualTo(new java.math.BigDecimal("-0.02"));
        price.setScale(1);
        assertThat(InsertLiteralRows.decode(plan.build().toByteString(), columns)).isEmpty();
        price.setScale(2);
        decimal.setValue(ByteString.copyFrom(new byte[15]));
        assertThatThrownBy(() -> InsertLiteralRows.decode(plan.build().toByteString(), columns))
                .isInstanceOf(IllegalArgumentException.class);
        bytes[15] = 0;
        decimal.setValue(ByteString.copyFrom(bytes));
        assertThatThrownBy(() -> InsertLiteralRows.decode(plan.build().toByteString(), columns))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static TaskRequest task(String values) {
        var root = CalciteSchema.createRootSchema(false);
        var metadata = new ConnectorTableMetadata(new SchemaTableName("schema", "events"), List.of("id"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)), Map.of());
        root.plus().add("events", new MetadataResolvedTable(metadata));
        var compiler = new SqlCompiler(new PangrovaPlanner(root, List.of("")),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var plan = ByteString.copyFrom(compiler.compile("INSERT INTO events VALUES " + values));
        var task = TaskRequest.newBuilder().setSubstraitPlan(plan).setSubstraitPlanChecksum(
                ProtocolChecksums.sha256(plan)).setTaskKind(TaskKind.TASK_KIND_WRITE);
        task.getAttemptBuilder().setQueryOrJobId("query").setTaskId("task").setPlanEpoch(1)
                .setFencingToken(5).getExecutionOwnerBuilder()
                .setOwnerId("node").setOwnerIncarnation("boot").setFencingToken(5);
        task.getSecurityBuilder().setPrincipal("writer").setTenantId("tenant");
        task.getExecutionOptionsBuilder().getWriteBuilder().setTargetTable("fixture.schema.table")
                .setWriteMode("INSERT").getOutputBindingBuilder().getConnectorBuilder().getOutputHandleBuilder()
                .addWriteColumnNames("id");
        return task.build();
    }

    private static NativeWriteCommitTracker.WriteCommitState state(TaskRequest task) {
        return state(task, FRAGMENT);
    }

    private static NativeWriteCommitTracker.WriteCommitState state(TaskRequest task, byte[] manifest) {
        var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("writer", "fixture",
                "schema", null, null, Map.of(), "tenant", null, "query"));
        var state = new NativeWriteCommitTracker.WriteCommitState("fixture", new ConnectorOutputTableHandle() {
            @Override
            public java.util.Optional<SchemaTableName> targetTable() {
                return java.util.Optional.of(new SchemaTableName("schema", "table"));
            }
        }, session, task.getExecutionOptions().getWrite().getOutputBinding().toByteArray(),
                CoordinatorWriteReceiptFixtures.receipt(), new WriteAllocationIntent("INSERT", Map.of()), null, null);
        state.addFragment(manifest.clone());
        return state;
    }

    private static TaskStatusReport finished(TaskRequest task) {
        var terminal = TaskReport.newBuilder().setAttempt(task.getAttempt())
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE).setState(TaskState.TASK_STATE_FINISHED)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setNativeTaskStats(NativeTaskStats.getDefaultInstance())
                .setOutputManifestChecksum(ProtocolChecksums.sha256(FRAGMENT));
        terminal.getCoverageBuilder().setCompletionState(CompletionState.COMPLETION_STATE_COMPLETE);
        return TaskStatusReport.fromEvidence(task.getAttempt(), "WRITE", "worker", "FINISHED", null,
                null, null, 1, 1, TaskReportEvidence.encode(terminal.build()));
    }
}
