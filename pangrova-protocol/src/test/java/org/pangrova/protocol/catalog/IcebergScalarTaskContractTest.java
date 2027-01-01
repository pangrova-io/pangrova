package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.AggregateRel;
import io.substrait.proto.ExecutionBehavior;
import io.substrait.proto.Expression;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.evaluation.IndexEvalHint;
import org.pangrova.indexing.api.evaluation.SplitIndexEvalResult;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergScalarTaskContractTest {
    private static final UUID INDEX = UUID.fromString("00000000-0000-4000-8000-000000000066");
    private static final String ATTEMPT = "00000000-0000-4000-8000-000000000077";
    private static final RelCommon DIRECT =
            RelCommon.newBuilder().setDirect(RelCommon.Direct.getDefaultInstance()).build();

    @Test
    void bindsOriginalFilterHintAndVersionWithoutUsingBareCount() throws Exception {
        var task = task(plan(24), 24, IndexType.BTREE, "version-1");
        var selected = IcebergScalarTaskContract.inspect(task);
        assertThat(selected.id()).isEqualTo(INDEX);
        assertThat(java.util.HexFormat.of().formatHex(selected.artifact().toByteArray()))
                .isEqualTo("523e2a245ca24974e99804b73b6943cef24a47061a982dc6b77755c24f353089");
        assertThat(selected.field()).isEqualTo("id");
        assertThat(selected.value()).isEqualTo(24);
        var proof = proof(task, selected, 9);
        assertThat(IcebergReadTaskContract.require(task, proof))
                .isEqualTo(CanonicalTaskAdmissionSeals.create(task));
        assertThatThrownBy(() -> IcebergReadTaskContract.prefix(task))
                .isInstanceOf(IllegalArgumentException.class);
        for (var other :
                List.of(
                        task(plan(24), 24, IndexType.HASH, "version-1"),
                        task(plan(24), 24, IndexType.BTREE, "version-2"),
                        task(plan(25), 25, IndexType.BTREE, "version-1"))) {
            assertThatThrownBy(() -> IcebergScalarTaskContract.require(other, proof))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> IcebergScalarTaskContract.require(task, proof(task, selected, 0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IcebergScalarTaskContract.require(task, proof.substring(0, 77)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsRemovedOrChangedPredicateEvenWithOriginalHint() {
        var plan = plan(24);
        var ag = plan.getRelations(0).getRoot().getInput().getAggregate();
        var removed = plan.toBuilder();
        removed.getRelationsBuilder(0)
                .getRootBuilder()
                .getInputBuilder()
                .getAggregateBuilder()
                .setInput(ag.getInput().getFilter().getInput());
        var wrongCount = plan.toBuilder();
        wrongCount
                .getRelationsBuilder(0)
                .getRootBuilder()
                .getInputBuilder()
                .getAggregateBuilder()
                .addGroupingExpressions(SubstraitRelationLayout.rootFieldReference(0));
        for (var different : List.of(plan(25), removed.build(), wrongCount.build())) {
            assertThatThrownBy(
                            () ->
                                    IcebergScalarTaskContract.inspect(
                                            task(different, 24, IndexType.BTREE, "version-1")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static ByteString proof(
            TaskRequest task, IcebergScalarTaskContract.Selected sel, long epoch) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            IcebergScalarTaskContract.prefix(task).writeTo(out);
            for (long n : new long[] {5, 1, 6, 8, 12}) out.writeLong(n);
            byte[] roster = new byte[64];
            java.util.Arrays.fill(roster, (byte) 0x34);
            out.write(roster);
            for (var text : List.of("warehouse", "iceberg-inc", "raw", "events")) text(out, text);
            out.writeLong(INDEX.getMostSignificantBits());
            out.writeLong(INDEX.getLeastSignificantBits());
            out.writeInt(sel.generation());
            out.writeLong(epoch);
            sel.artifact().writeTo(out);
            text(out, "id");
            out.writeLong(24);
            out.write(1);
        }
        return ByteString.copyFrom(bytes.toByteArray());
    }

    private static void text(DataOutputStream out, String text) throws Exception {
        byte[] bytes = text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static TaskRequest task(Plan plan, long value, IndexType kind, String version) {
        var base = IcebergReadTaskContractTest.split("file-3");
        var key =
                "warehouse/17/indexes/v3/warehouse/raw/events/"
                        + INDEX
                        + "/g0/"
                        + ATTEMPT
                        + "/"
                        + Sha256Digests.sha256Hex(base.getOpaqueLocation()).substring(0, 32)
                        + ".idx";
        var receipt = new ExactObjectRevision(StorageType.S3, "a4".repeat(32), key, version, 256);
        var hint =
                new IndexEvalHint(
                        INDEX.toString(),
                        kind,
                        new EqualTo("id", value),
                        "s3://bucket/" + key,
                        0,
                        256,
                        "98".repeat(32),
                        Optional.of(receipt),
                        "iceberg-inc",
                        1);
        var split =
                IndexEvalHintProtoCodec.withHints(
                        base,
                        new SplitIndexEvalResult(
                                Map.of(), Map.of(base.getOpaqueLocation(), List.of(hint))));
        var request =
                CanonicalTaskRequestTestFixture.builder(
                                "task", "query", TaskKind.TASK_KIND_READ, plan.toByteArray())
                        .addSplits(split);
        request.getAttemptBuilder()
                .setWorkerExecutionIdentity(
                        WorkerExecutionIdentity.newBuilder()
                                .setAdmissionDomainId("12345678-1234-4234-9234-123456789000")
                                .setIncarnationId("12345678-1234-4234-9234-123456789001"));
        request.setTraceContext(request.getTraceContext());
        request.getResourceGrantBuilder().setShuffleBufferBytes(65536);
        request.getSecurityBuilder().setPolicyContextHash("a".repeat(64));
        request.getExecutionOptionsBuilder()
                .setDirectResultOutput(true)
                .putSessionProperties("pangrova.policy_context_hash", "a".repeat(64));
        return request.build();
    }

    private static Plan plan(long value) {
        var sc =
                Rel.newBuilder()
                        .setRead(
                                ReadRel.newBuilder()
                                        .setCommon(DIRECT)
                                        .setBaseSchema(
                                                NamedStruct.newBuilder()
                                                        .addNames("id")
                                                        .setStruct(
                                                                Type.Struct.newBuilder()
                                                                        .setNullability(
                                                                                Type.Nullability
                                                                                        .NULLABILITY_REQUIRED)
                                                                        .addTypes(
                                                                                Type.newBuilder()
                                                                                        .setI64(
                                                                                                Type
                                                                                                        .I64
                                                                                                        .newBuilder()
                                                                                                        .setNullability(
                                                                                                                Type
                                                                                                                        .Nullability
                                                                                                                        .NULLABILITY_NULLABLE)))))
                                        .setNamedTable(
                                                ReadRel.NamedTable.newBuilder()
                                                        .addAllNames(
                                                                List.of(
                                                                        "warehouse",
                                                                        "raw",
                                                                        "events"))));
        var predicate =
                Expression.newBuilder()
                        .setScalarFunction(
                                Expression.ScalarFunction.newBuilder()
                                        .setFunctionReference(2)
                                        .setOutputType(
                                                Type.newBuilder()
                                                        .setBool(
                                                                Type.Boolean.newBuilder()
                                                                        .setNullability(
                                                                                Type.Nullability
                                                                                        .NULLABILITY_NULLABLE)))
                                        .addArguments(
                                                FunctionArgument.newBuilder()
                                                        .setValue(
                                                                SubstraitRelationLayout
                                                                        .rootFieldReference(0)))
                                        .addArguments(
                                                FunctionArgument.newBuilder()
                                                        .setValue(
                                                                Expression.newBuilder()
                                                                        .setLiteral(
                                                                                Expression.Literal
                                                                                        .newBuilder()
                                                                                        .setI64(
                                                                                                value)))));
        var filter =
                Rel.newBuilder()
                        .setFilter(
                                FilterRel.newBuilder()
                                        .setCommon(DIRECT)
                                        .setInput(sc)
                                        .setCondition(predicate));
        var result =
                Rel.newBuilder()
                        .setAggregate(
                                AggregateRel.newBuilder()
                                        .setCommon(DIRECT)
                                        .setInput(filter)
                                        .addGroupings(AggregateRel.Grouping.getDefaultInstance())
                                        .addMeasures(
                                                AggregateRel.Measure.newBuilder()
                                                        .setMeasure(ManagedReadPlan.COUNT_ALL)));
        var p =
                Plan.newBuilder()
                        .setVersion(SubstraitProtocolVersion.build())
                        .setExecutionBehavior(
                                ExecutionBehavior.newBuilder()
                                        .setVariableEvalMode(
                                                ExecutionBehavior.VariableEvaluationMode
                                                        .VARIABLE_EVALUATION_MODE_PER_PLAN))
                        .addRelations(
                                PlanRel.newBuilder()
                                        .setRoot(
                                                RelRoot.newBuilder()
                                                        .addNames("EXPR$0")
                                                        .setInput(result)));
        int a = 1;
        for (var n : List.of("aggregate_generic", "comparison")) {
            p.addExtensionUrns(
                    SimpleExtensionURN.newBuilder()
                            .setExtensionUrnAnchor(a)
                            .setUrn("extension:io.substrait:functions_" + n));
            p.addExtensions(
                    SimpleExtensionDeclaration.newBuilder()
                            .setExtensionFunction(
                                    SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                                            .setFunctionAnchor(a)
                                            .setExtensionUrnReference(a)
                                            .setName(a == 1 ? "count:" : "equal:")));
            a++;
        }
        return p.build();
    }
}
