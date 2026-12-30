package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.AggregateRel;
import io.substrait.proto.ExecutionBehavior;
import io.substrait.proto.Expression;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import io.substrait.proto.Plan;
import io.substrait.proto.RelCommon;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** A separate approval class: ordinary unfiltered COUNT neither admits this indexed plan nor accepts its hint. */
public final class IcebergScalarTaskContract {
    private static final RelCommon DIRECT =
            RelCommon.newBuilder().setDirect(RelCommon.Direct.getDefaultInstance()).build();

    private IcebergScalarTaskContract() {}

    public record Selected(
            UUID id, int generation, String field, long value, ByteString artifact) {}

    /** Require the actual, still present filter and original count. Hints never replace the SQL residual. */
    public static Selected inspect(TaskRequest task) {
        var split = ManagedReadPlan.requireEnvelope(task);
        ExactSourceReadContract.require(split);
        if (!split.hasIcebergExactTableRoot()
                || split.getFileDetail().getIndexEvalHintsCount() != 1) throw denied();
        var hint = IndexEvalHintProtoCodec.extractHints(split).get(0);
        if (hint.originalRevision().isEmpty()
                || !(hint.predicate() instanceof EqualTo eq)
                || !(eq.value() instanceof Long value)) throw denied();
        var plan = ManagedReadPlan.parse(task.getSubstraitPlan());
        var equality =
                NativeScalarIndexReadCodec.inspectOriginalPredicate(plan, split.getSourceId())
                        .orElseThrow(IcebergScalarTaskContract::denied);
        if (!eq.column().equals(equality.fieldName())
                || value.longValue() != equality.value()
                || !eq.column().matches("[a-z_][a-z0-9_]{0,127}")) throw denied();
        requireCount(plan);
        var original = hint.originalRevision().orElseThrow();
        var hash = Sha256Digests.sha256();
        hash.update("PANGROVA-ICEBERG-SCALAR-INDEX-ACK-V1\0".getBytes(StandardCharsets.US_ASCII));
        if (switch (hint.indexType()) {
            case BTREE, BLOOM_FILTER, BITMAP, HASH -> false;
            default -> true;
        }) throw denied();
        hash.update((byte) hint.indexType().getStableId());
        hash.update(ByteBuffer.allocate(Long.BYTES).putLong(value).array());
        frame(hash, hint.indexFilePath());
        hash.update(
                (byte)
                        switch (original.provider()) {
                            case S3 -> 1;
                            case OSS -> 2;
                            default -> throw denied();
                        });
        hash.update(HexFormat.of().parseHex(original.scopeSha256()));
        frame(hash, original.objectKey());
        frame(hash, original.versionId());
        hash.update(ByteBuffer.allocate(8).putLong(original.sizeBytes()).array());
        hash.update(HexFormat.of().parseHex(hint.checksum()));
        return new Selected(
                UUID.fromString(hint.indexId()),
                hint.generation(),
                eq.column(),
                value,
                ByteString.copyFrom(hash.digest()));
    }

    private static void requireCount(Plan plan) {
        var root = plan.getRelations(0).getRoot();
        var ag = root.getInput().getAggregate();
        var filter = ag.getInput().getFilter();
        if (!root.getInput().hasAggregate()
                || root.getNamesCount() != 1
                || plan.getExtensionsCount() != 2
                || plan.getExtensionUrnsCount() != 2
                || plan.hasAdvancedExtensions()
                || !plan.getUnknownFields().asMap().isEmpty()
                || !root.getUnknownFields().asMap().isEmpty()
                || !ag.getInput().hasFilter()
                || ag.getMeasuresCount() != 1
                || !ag.getCommon().equals(DIRECT)
                || !(ag.getGroupingsList().isEmpty()
                        || ag.getGroupingsList()
                                .equals(List.of(AggregateRel.Grouping.getDefaultInstance())))
                || !filter.getCommon().equals(DIRECT)) throw denied();
        var measure = ag.getMeasures(0);
        int anchor = measure.getMeasure().getFunctionReference();
        var defs =
                plan.getExtensionsList().stream()
                        .filter(
                                d ->
                                        d.hasExtensionFunction()
                                                && d.getExtensionFunction().getFunctionAnchor()
                                                        == anchor)
                        .toList();
        if (defs.size() != 1
                || !defs.get(0).getExtensionFunction().getName().equals("count:")
                || !plan.getExtensionUrnsList().stream()
                        .anyMatch(
                                u ->
                                        u.getExtensionUrnAnchor()
                                                        == defs.get(0)
                                                                .getExtensionFunction()
                                                                .getExtensionUrnReference()
                                                && u.getUrn()
                                                        .equals(
                                                                "extension:io.substrait:functions_aggregate_generic"))
                || !measure.equals(
                        AggregateRel.Measure.newBuilder()
                                .setMeasure(
                                        ManagedReadPlan.COUNT_ALL.toBuilder()
                                                .setFunctionReference(anchor))
                                .build())) throw denied();
        var read = filter.getInput().getRead();
        // Rebuild the complete operation rather than treating a superficially equivalent predicate
        // as enough. This excludes hints, read options, emit remaps, user-defined type variations,
        // aliases/subqueries and extra relations or function options from this narrow purpose.
        var ns = read.getBaseSchema();
        var structure = Type.Struct.newBuilder().setNullability(ns.getStruct().getNullability());
        if (ns.getStruct().getNullability() != Type.Nullability.NULLABILITY_REQUIRED
                || ns.getNamesCount() == 0
                || ns.getNamesCount() != ns.getStruct().getTypesCount()) throw denied();
        for (var t : ns.getStruct().getTypesList()) {
            if (!t.hasI64() || !valid(t.getI64().getNullability())) throw denied();
            structure.addTypes(
                    Type.newBuilder()
                            .setI64(
                                    Type.I64
                                            .newBuilder()
                                            .setNullability(t.getI64().getNullability())));
        }
        var scan =
                Rel.newBuilder()
                        .setRead(
                                ReadRel.newBuilder()
                                        .setCommon(DIRECT)
                                        .setBaseSchema(
                                                NamedStruct.newBuilder()
                                                        .addAllNames(ns.getNamesList())
                                                        .setStruct(structure))
                                        .setNamedTable(
                                                ReadRel.NamedTable.newBuilder()
                                                        .addAllNames(
                                                                read.getNamedTable()
                                                                        .getNamesList())))
                        .build();
        var fn = filter.getCondition().getScalarFunction();
        if (!valid(fn.getOutputType().getBool().getNullability())
                || anchor == fn.getFunctionReference()) throw denied();
        var canonicalFunction =
                Expression.ScalarFunction.newBuilder()
                        .setFunctionReference(fn.getFunctionReference())
                        .setOutputType(
                                Type.newBuilder()
                                        .setBool(
                                                Type.Boolean.newBuilder()
                                                        .setNullability(
                                                                fn.getOutputType()
                                                                        .getBool()
                                                                        .getNullability())));
        for (var arg : fn.getArgumentsList())
            canonicalFunction.addArguments(FunctionArgument.newBuilder().setValue(arg.getValue()));
        var filtered =
                Rel.newBuilder()
                        .setFilter(
                                io.substrait.proto.FilterRel.newBuilder()
                                        .setCommon(DIRECT)
                                        .setInput(scan)
                                        .setCondition(
                                                Expression.newBuilder()
                                                        .setScalarFunction(canonicalFunction)));
        var counted =
                Rel.newBuilder()
                        .setAggregate(
                                AggregateRel.newBuilder()
                                        .setCommon(DIRECT)
                                        .setInput(filtered)
                                        .addAllGroupings(ag.getGroupingsList())
                                        .addMeasures(measure));
        var expected =
                Plan.newBuilder()
                        .setVersion(
                                org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                        .setExecutionBehavior(
                                ExecutionBehavior.newBuilder()
                                        .setVariableEvalMode(
                                                ExecutionBehavior.VariableEvaluationMode
                                                        .VARIABLE_EVALUATION_MODE_PER_PLAN))
                        .addRelations(
                                PlanRel.newBuilder()
                                        .setRoot(
                                                RelRoot.newBuilder()
                                                        .addNames(root.getNames(0))
                                                        .setInput(counted)));
        for (var urn : plan.getExtensionUrnsList())
            expected.addExtensionUrns(
                    SimpleExtensionURN.newBuilder()
                            .setExtensionUrnAnchor(urn.getExtensionUrnAnchor())
                            .setUrn(urn.getUrn()));
        for (var def : plan.getExtensionsList()) {
            var f = def.getExtensionFunction();
            expected.addExtensions(
                    SimpleExtensionDeclaration.newBuilder()
                            .setExtensionFunction(
                                    SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                                            .setFunctionAnchor(f.getFunctionAnchor())
                                            .setExtensionUrnReference(f.getExtensionUrnReference())
                                            .setName(f.getName())));
        }
        if (!plan.equals(expected.build())) throw denied();
    }

    private static boolean valid(Type.Nullability nullability) {
        return nullability == Type.Nullability.NULLABILITY_REQUIRED
                || nullability == Type.Nullability.NULLABILITY_NULLABLE;
    }

    public static ByteString prefix(TaskRequest task) {
        inspect(task);
        var split = task.getSplits(0);
        var unhinted =
                DataSplitProtoCodec.withFileDetail(
                        split, split.getFileDetail().toBuilder().clearIndexEvalHints().build());
        return ByteString.copyFrom(
                ByteBuffer.allocate(4 + 32 + 32 + 8)
                        .put(SubmitTaskRequest.ICEBERG_SCALAR_PREFIX.toByteArray())
                        .put(task.getSubstraitPlanChecksum().getDigest().toByteArray())
                        .put(IcebergReadTaskContract.revision(unhinted))
                        .putLong(split.getFileDetail().getIceberg().getSnapshotId())
                        .array());
    }

    /** Validate the signed coordinates independently against exactly what the Worker was asked to read. */
    public static void require(TaskRequest task, ByteString approval) {
        var selected = inspect(task);
        if (!approval.startsWith(prefix(task))
                || approval.size() > SubmitTaskRequest.MAX_READ_APPROVAL_BYTES) throw denied();
        var bytes = approval.asReadOnlyByteBuffer();
        if (bytes.remaining() <= 4 + 32 + 32 + 8 + 5 * 8 + 2 * 32) throw denied();
        bytes.position(4 + 32 + 32 + 8);
        if (bytes.getLong() <= 0
                || bytes.getLong() != task.getSplits(0).getCatalog().getCatalogRevision())
            throw denied();
        if (new UUID(bytes.getLong(), bytes.getLong()).equals(new UUID(0, 0))
                || bytes.getLong() <= 0) throw denied();
        if (ByteString.copyFrom(bytes, 32).equals(ByteString.copyFrom(new byte[32]))
                || ByteString.copyFrom(bytes, 32).equals(ByteString.copyFrom(new byte[32])))
            throw denied();
        var split = task.getSplits(0);
        if (!text(bytes).equals(split.getCatalog().getCatalogName())
                || !text(bytes).equals(split.getCatalog().getCatalogIncarnationId())
                || !String.join(".", split.getCatalog().getCatalogName(), text(bytes), text(bytes))
                        .equals(split.getSourceId())
                || bytes.remaining() < 16 + 4 + 8 + 32 + 4 + 8
                || !new UUID(bytes.getLong(), bytes.getLong()).equals(selected.id())
                || bytes.getInt() != selected.generation()
                || bytes.getLong() <= 0
                || !ByteString.copyFrom(bytes, 32).equals(selected.artifact())
                || !text(bytes).equals(selected.field())
                || bytes.remaining() <= Long.BYTES
                || bytes.getLong() != selected.value()
                || !bytes.hasRemaining()) throw denied();
    }

    private static void frame(MessageDigest hash, String text) {
        byte[] b = text.getBytes(StandardCharsets.UTF_8);
        if (b.length > 65535) throw denied();
        hash.update(ByteBuffer.allocate(2).putShort((short) b.length).array());
        hash.update(b);
    }

    private static String text(ByteBuffer b) {
        if (b.remaining() < 4) throw denied();
        int n = b.getInt();
        if (n <= 0 || n > b.remaining()) throw denied();
        var t = ByteString.copyFrom(b, n);
        if (!t.isValidUtf8()) throw denied();
        return t.toStringUtf8();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected an original i64 scalar-index COUNT task");
    }
}
