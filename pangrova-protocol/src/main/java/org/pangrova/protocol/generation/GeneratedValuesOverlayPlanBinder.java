package org.pangrova.protocol.generation;

import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import io.substrait.proto.Expression;
import io.substrait.proto.FilterRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.Type;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.CapabilityInvocation;
import org.pangrova.protocol.v2.NamedExpressionArgument;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TableFunctionDetail;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** Inserts exact published generated-value reads below already compiled policy expressions. */
public final class GeneratedValuesOverlayPlanBinder {
    private static final String SOURCE_OBJECT = "$pangrova$source_object_id";
    private static final String POSITION = "$pangrova$row_position";

    private GeneratedValuesOverlayPlanBinder() {}

    /** Describes a read-local replacement; the unsigned artifact template contains no physical objects. */
    public record ReadOverlay(int readOrdinal, List<String> table, String targetColumn, OperatorBinding binding) {
        public ReadOverlay {
            table = List.copyOf(table);
            Objects.requireNonNull(targetColumn, "targetColumn");
            Objects.requireNonNull(binding, "binding");
            if (readOrdinal < 0 || table.size() != 3
                    || table.stream().anyMatch(String::isBlank) || targetColumn.isBlank()
                    || binding.getPlanNodeId().isBlank() || binding.getArtifactsCount() != 1
                    || (!binding.getCapability().equals(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef())
                        && !binding.getCapability().equals(
                                BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef()))) {
                throw new IllegalArgumentException("Generated overlay requires an exact read and template");
            }
        }
    }

    /** A scan and the input-preserving operators that can prove which of its fields are unused. */
    public record ReadSite(ReadRel read, Rel parent, Rel grandparent) {
        /** Reports whether the scan value can affect an expression or surviving output. */
        public boolean usesColumn(String name) {
            int width = read.getBaseSchema().getStruct().getTypesCount();
            int field = SubstraitRelationLayout.topLevelNames(read.getBaseSchema()).indexOf(name);
            if (field < 0) return false;
            var base = new BitSet(width);
            base.set(field);
            if (read.hasProjection() || (read.hasFilter() && references(read.getFilter(), base))
                    || (read.hasBestEffortFilter() && references(read.getBestEffortFilter(), base))) {
                return true;
            }
            List<Integer> emit = SubstraitRelationLayout.outputMapping(read.getCommon(), width);
            var observed = outputFields(base, emit);
            Rel consumer = parent;
            int inputWidth = emit.size();
            if (consumer != null && consumer.hasFilter()) {
                var filter = consumer.getFilter();
                if (references(filter.getCondition(), observed)) return true;
                var filterEmit = SubstraitRelationLayout.outputMapping(filter.getCommon(), inputWidth);
                observed = outputFields(observed, filterEmit);
                inputWidth = filterEmit.size();
                consumer = grandparent;
            }
            if (observed.isEmpty()) return false;
            if (consumer == null || !consumer.hasProject()) return true;
            var project = consumer.getProject();
            for (var expression : project.getExpressionsList()) {
                if (references(expression, observed)) return true;
            }
            var projectEmit = SubstraitRelationLayout.outputMapping(
                    project.getCommon(), Math.addExact(inputWidth, project.getExpressionsCount()));
            return projectEmit.stream().anyMatch(observed::get);
        }
    }

    private static BitSet outputFields(BitSet inputs, List<Integer> emit) {
        var output = new BitSet(emit.size());
        for (int ordinal = 0; ordinal < emit.size(); ordinal++) {
            if (inputs.get(emit.get(ordinal))) output.set(ordinal);
        }
        return output;
    }

    private static boolean references(Message message, BitSet fields) {
        if (fields.isEmpty()) return false;
        if (message instanceof Expression.FieldReference reference) {
            return !reference.hasRootReference() || !reference.hasDirectReference()
                    || !reference.getDirectReference().hasStructField()
                    || fields.get(reference.getDirectReference().getStructField().getField());
        }
        if (message instanceof Any || message instanceof Expression.Subquery
                || !message.getUnknownFields().asMap().isEmpty()) return true;
        for (var entry : message.getAllFields().entrySet()) {
            var descriptor = entry.getKey();
            if (descriptor.getJavaType() != FieldDescriptor.JavaType.MESSAGE) continue;
            if (descriptor.isRepeated()) {
                for (var value : (List<?>) entry.getValue()) {
                    if (references((Message) value, fields)) return true;
                }
            } else if (references((Message) entry.getValue(), fields)) {
                return true;
            }
        }
        return false;
    }

    /** Selects overlays from the live plan and encodes the bound wire message. */
    public static BoundExecutionPlan resolve(Plan plan, Function<List<ReadSite>, List<ReadOverlay>> selectOverlays) {
        List<ReadSite> reads = new ArrayList<>();
        rewrite(plan, (relation, parent, grandparent) -> {
            reads.add(new ReadSite(relation.getRead(), parent, grandparent));
            return relation;
        });
        var overlays = selectOverlays.apply(List.copyOf(reads));
        if (!overlays.isEmpty()) return bind(plan, overlays, false);
        return new BoundExecutionPlan(plan.toByteArray(), List.of());
    }

    /**
     * Replaces the vector of the original Native index build without changing its physical row locator.
     * This performs only plan binding; it grants neither publication access nor index admission.
     */
    public static BoundExecutionPlan bindNativeVectorBuild(Plan plan, ReadOverlay requested) {
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()
                || plan.getRelations(0).getRoot().getNamesCount() != 0
                || !plan.getRelations(0).getRoot().getInput().hasExtensionSingle()
                || requested.readOrdinal() != 0) {
            throw new IllegalArgumentException("Generated Native vector build requires one canonical artifact sink");
        }
        var sink = plan.getRelations(0).getRoot().getInput().getExtensionSingle();
        try {
            var envelope = sink.getDetail().unpack(RelationDetailEnvelope.class);
            var detail = envelope.getArtifactBuild();
            var capability = detail.getInvocation().getCapability();
            if (envelope.getSchemaVersion() != 1 || !envelope.hasArtifactBuild() || sink.hasCommon()
                    || !List.of(BuiltInCapabilityCatalog.hnswArtifactBuildPlanRef(),
                    BuiltInCapabilityCatalog.ivfPqArtifactBuildPlanRef(),
                    BuiltInCapabilityCatalog.diskAnnArtifactBuildPlanRef()).contains(capability)
                    || !detail.getInputFieldsList().equals(List.of(POSITION, requested.targetColumn()))
                    || !sink.getInput().hasRead()
                    || !detail.getInvocation().getArgumentsList().equals(List.of(
                            argument("row_position", 0), argument("vector", 1)))) {
                throw new IllegalArgumentException("Generated Native vector build differs from the original sink");
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Generated Native vector build has invalid artifact detail", malformed);
        }
        return bind(plan, List.of(requested), true);
    }

    private static BoundExecutionPlan bind(Plan plan, List<ReadOverlay> overlays, boolean nativeVectorBuild) {
        Map<Integer, List<ReadOverlay>> byRead = new HashMap<>();
        for (var overlay : overlays) {
            var values = byRead.computeIfAbsent(overlay.readOrdinal(), ignored -> new ArrayList<>());
            if (values.stream().anyMatch(value -> value.targetColumn().equals(overlay.targetColumn()))) {
                throw new IllegalArgumentException("Generated overlay target is duplicated");
            }
            values.add(overlay);
        }
        List<OperatorBinding> bindings = new ArrayList<>();
        var ordinal = new java.util.concurrent.atomic.AtomicInteger();
        Plan rewritten = rewrite(plan, (relation, parent, grandparent) -> {
            var requested = byRead.get(ordinal.getAndIncrement());
            return requested == null ? relation : bindRead(relation.getRead(), requested, bindings, nativeVectorBuild);
        });
        if (bindings.size() != overlays.size()) {
            throw new IllegalArgumentException("Generated overlays must match exactly one serialized read each");
        }
        return new BoundExecutionPlan(rewritten.toByteArray(), bindings);
    }

    private static Rel bindRead(ReadRel read, List<ReadOverlay> overlays,
                                List<OperatorBinding> bindings, boolean nativeVectorBuild) {
        requirePhysicalRead(read, overlays);
        ReadLayout layout = prepareRead(read, overlays, nativeVectorBuild);
        NamedStruct schema = read.getBaseSchema();
        Map<Integer, ReadOverlay> targets = layout.targets();
        List<Integer> kept = layout.kept();
        Rel relation = layout.relation();
        NamedStruct currentSchema = layout.schema();
        Map<Integer, Integer> replacements = new HashMap<>();
        for (var entry : targets.entrySet().stream().sorted(Map.Entry.comparingByKey()).toList()) {
            String nodeId = entry.getValue().binding().getPlanNodeId();
            replacements.put(entry.getKey(), currentSchema.getStruct().getTypesCount());
            currentSchema = currentSchema.toBuilder().addNames(
                            SubstraitRelationLayout.topLevelNames(schema).get(entry.getKey()))
                    .setStruct(currentSchema.getStruct().toBuilder()
                            .addTypes(schema.getStruct().getTypes(entry.getKey())))
                    .build();
            relation = overlay(relation, currentSchema, nodeId, layout.sourceField(), layout.positionField(),
                    entry.getValue().binding().getCapability());
            bindings.add(entry.getValue().binding());
        }
        var restored = RelCommon.Emit.newBuilder();
        for (int field = 0; field < schema.getStruct().getTypesCount(); field++) {
            restored.addOutputMapping(targets.containsKey(field) ? replacements.get(field) : kept.indexOf(field));
        }
        relation = Rel.newBuilder().setProject(ProjectRel.newBuilder().setInput(relation)
                .setCommon(RelCommon.newBuilder().setEmit(restored))).build();
        if (read.hasFilter()) {
            relation = Rel.newBuilder().setFilter(FilterRel.newBuilder()
                    .setInput(relation).setCondition(read.getFilter())).build();
        }
        var originalEmit = RelCommon.Emit.newBuilder().addAllOutputMapping(layout.original());
        return Rel.newBuilder().setProject(ProjectRel.newBuilder().setInput(relation)
                .setCommon(RelCommon.newBuilder().setEmit(originalEmit))).build();
    }

    private static ReadLayout prepareRead(ReadRel read, List<ReadOverlay> overlays, boolean nativeVectorBuild) {
        NamedStruct schema = read.getBaseSchema();
        List<String> names = SubstraitRelationLayout.topLevelNames(schema);
        if (names.contains(SOURCE_OBJECT) || (!nativeVectorBuild && names.contains(POSITION))) {
            throw new IllegalArgumentException("Generated physical read schema is invalid");
        }
        if (nativeVectorBuild && (!names.equals(List.of(POSITION, overlays.get(0).targetColumn()))
                || !schema.getStruct().getTypes(0).hasI64()
                || schema.getStruct().getTypes(0).getI64().getNullability()
                        != Type.Nullability.NULLABILITY_REQUIRED
                || read.hasFilter() || read.hasBestEffortFilter() || read.hasCommon())) {
            throw new IllegalArgumentException(
                    "Generated Native vector build requires the exact physical row position");
        }
        int fields = schema.getStruct().getTypesCount();
        List<Integer> original = SubstraitRelationLayout.outputMapping(read.getCommon(), fields);
        Map<Integer, ReadOverlay> targets = targetFields(schema, overlays);
        List<Integer> kept = java.util.stream.IntStream.range(0, fields).boxed()
                .filter(field -> !targets.containsKey(field)).toList();
        var extended = schema.toBuilder().addNames(SOURCE_OBJECT)
                .setStruct(schema.getStruct().toBuilder()
                        .addTypes(Type.newBuilder().setString(Type.String.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_REQUIRED))));
        var emitted = RelCommon.Emit.newBuilder().addAllOutputMapping(kept).addOutputMapping(fields);
        if (!nativeVectorBuild) {
            extended.addNames(POSITION).getStructBuilder().addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED)));
            emitted.addOutputMapping(fields + 1);
        }
        NamedStruct currentSchema = SubstraitRelationLayout.projectSchema(
                extended.build(), emitted.getOutputMappingList());
        // The original generated value is virtual, not a physical connector field.
        // Selected retained readers cannot prune a locator-bearing ReadRel by emit;
        // freeze the actual physical columns rather than asking them to read the virtual target.
        Rel relation = Rel.newBuilder().setRead(read.toBuilder().setBaseSchema(currentSchema)
                .clearFilter().clearBestEffortFilter()
                .setCommon(read.getCommon().toBuilder().clearEmit())).build();

        return new ReadLayout(original, targets, kept, relation, currentSchema, kept.size(),
                nativeVectorBuild ? kept.indexOf(0) : kept.size() + 1);
    }

    private record ReadLayout(List<Integer> original, Map<Integer, ReadOverlay> targets, List<Integer> kept,
                              Rel relation, NamedStruct schema, int sourceField, int positionField) {}

    private static void requirePhysicalRead(ReadRel read, List<ReadOverlay> overlays) {
        if (!read.hasNamedTable() || !read.hasBaseSchema() || read.hasProjection()
                || overlays.stream().anyMatch(value -> !value.table().equals(read.getNamedTable().getNamesList()))) {
            throw new IllegalArgumentException("Generated overlay requires a complete named physical read");
        }
    }

    private static Map<Integer, ReadOverlay> targetFields(NamedStruct schema, List<ReadOverlay> overlays) {
        Map<Integer, ReadOverlay> targets = new HashMap<>();
        List<String> names = SubstraitRelationLayout.topLevelNames(schema);
        for (var overlay : overlays) {
            int field = names.indexOf(overlay.targetColumn());
            if (field < 0 || targets.put(field, overlay) != null
                    || names.lastIndexOf(overlay.targetColumn()) != field) {
                throw new IllegalArgumentException("Generated target is absent, duplicated or not a read output");
            }
            Type type = schema.getStruct().getTypes(field);
            if (!type.hasList() || !type.getList().getType().hasFp32()) {
                throw new IllegalArgumentException("Generated target must be a compiled FLOAT vector");
            }
        }
        return targets;
    }

    private static Rel overlay(Rel input, NamedStruct output, String nodeId, int sourceField, int positionField,
                               org.pangrova.protocol.v2.CapabilityRef capability) {
        var invocation = CapabilityInvocation.newBuilder().setCapability(capability)
                .addArguments(argument("source_object_id", sourceField))
                .addArguments(argument("row_position", positionField));
        var detail = TableFunctionDetail.newBuilder().setPlanNodeId(nodeId)
                .setInvocation(invocation).setOutputSchema(output);
        return Rel.newBuilder().setExtensionSingle(io.substrait.proto.ExtensionSingleRel.newBuilder()
                .setInput(input).setDetail(Any.pack(RelationDetailEnvelope.newBuilder()
                        .setSchemaVersion(1).setTableFunction(detail).build()))).build();
    }

    private static NamedExpressionArgument argument(String name, int field) {
        return NamedExpressionArgument.newBuilder().setName(name)
                .setExpression(org.pangrova.protocol.substrait.SubstraitRelationLayout
                        .rootFieldReference(field)).build();
    }

    @FunctionalInterface
    private interface ReadRewriter {
        Rel rewrite(Rel relation, Rel parent, Rel grandparent);
    }

    private static Plan rewrite(Plan plan, ReadRewriter rewriter) {
        Plan.Builder changed = null;
        for (int index = 0; index < plan.getRelationsCount(); index++) {
            var relation = plan.getRelations(index);
            if (!relation.hasRoot()) throw new IllegalArgumentException("Generated query requires rooted fragments");
            var root = relation.getRoot();
            var input = root.getInput();
            Rel replacement = rewriteRel(input, null, null, rewriter);
            if (replacement != input) {
                if (changed == null) changed = plan.toBuilder();
                changed.setRelations(index, relation.toBuilder().setRoot(root.toBuilder().setInput(replacement)));
            }
        }
        return changed == null ? plan : changed.build();
    }

    private static Rel rewriteRel(Rel relation, Rel parent, Rel grandparent, ReadRewriter rewriter) {
        if (relation.hasRead()) return rewriter.rewrite(relation, parent, grandparent);
        FieldDescriptor active = relation.getDescriptorForType()
                .findFieldByNumber(relation.getRelTypeCase().getNumber());
        if (active == null || !relation.hasField(active)) {
            throw new IllegalArgumentException("Generated query contains an invalid relation");
        }
        Message payload = (Message) relation.getField(active);
        Message.Builder changed = null;
        for (var field : payload.getDescriptorForType().getFields()) {
            if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                    && field.getMessageType().getFullName().equals("substrait.Rel")) {
                changed = rewriteChild(payload, changed, field, relation, parent, rewriter);
            }
        }
        return changed == null ? relation : relation.toBuilder().setField(active, changed.build()).build();
    }

    private static Message.Builder rewriteChild(Message payload, Message.Builder changed, FieldDescriptor field,
            Rel parent, Rel grandparent, ReadRewriter rewriter) {
        if (field.isRepeated()) {
            for (int index = 0; index < payload.getRepeatedFieldCount(field); index++) {
                var child = (Rel) payload.getRepeatedField(field, index);
                Rel replacement = rewriteRel(child, parent, grandparent, rewriter);
                if (replacement != child) {
                    if (changed == null) changed = payload.toBuilder();
                    changed.setRepeatedField(field, index, replacement);
                }
            }
        } else if (payload.hasField(field)) {
            var child = (Rel) payload.getField(field);
            Rel replacement = rewriteRel(child, parent, grandparent, rewriter);
            if (replacement != child) {
                if (changed == null) changed = payload.toBuilder();
                changed.setField(field, replacement);
            }
        }
        return changed;
    }
}
