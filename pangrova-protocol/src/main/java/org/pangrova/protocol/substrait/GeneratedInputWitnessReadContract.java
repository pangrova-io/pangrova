package org.pangrova.protocol.substrait;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.generation.GeneratedInputWitnessArtifacts;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail;
import org.pangrova.protocol.v2.RelationDetailEnvelope;

import java.util.Optional;

/** Canonical generated-input leaf and output shape, independent of task placement and grants. */
@Internal
public final class GeneratedInputWitnessReadContract {
    private static final Type.Nullability REQUIRED = Type.Nullability.NULLABILITY_REQUIRED;
    private static final NamedStruct OUTPUT = NamedStruct.newBuilder()
            .addNames("source_object_id").addNames("ordinal").addNames("physical_position")
            .addNames("input_sha256").addNames("input_present").addNames("output_present")
            .setStruct(Type.Struct.newBuilder().setNullability(REQUIRED)
                    .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setBinary(Type.Binary.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(REQUIRED))))
            .build();

    private GeneratedInputWitnessReadContract() {}

    public static NamedStruct outputSchema() {
        return OUTPUT.toBuilder().build();
    }

    /** Construct the fixed complete leaf from the original materialized publication. */
    public static GeneratedInputWitnessReadDetail detail(String node, ArtifactBinding original) {
        var prepared = GeneratedInputWitnessArtifacts.prepare(original);
        var detail = GeneratedInputWitnessReadDetail.newBuilder().setPlanNodeId(node).setArtifact(original)
                .setRowCount(prepared.rows()).setObjectReadBytes(prepared.bytes()).setOutputSchema(OUTPUT).build();
        requireShape(detail);
        requireOriginalExtent(detail, prepared);
        return detail;
    }

    /** Validate the exact immutable input and output contract, without granting storage authority. */
    public static GeneratedInputWitnessArtifacts.Prepared requireDetail(GeneratedInputWitnessReadDetail detail) {
        requireShape(detail);
        var prepared = GeneratedInputWitnessArtifacts.prepare(detail.getArtifact());
        requireOriginalExtent(detail, prepared);
        return prepared;
    }

    private static void requireShape(GeneratedInputWitnessReadDetail detail) {
        if (!detail.getUnknownFields().asMap().isEmpty() || detail.getPlanNodeId().isBlank()
                || detail.getPlanNodeId().length() > 128 || !detail.hasArtifact()
                || !OUTPUT.equals(detail.getOutputSchema())) {
            throw new IllegalArgumentException("Generated input proof requires its fixed canonical result schema");
        }
    }

    private static void requireOriginalExtent(GeneratedInputWitnessReadDetail detail,
            GeneratedInputWitnessArtifacts.Prepared prepared) {
        var dimensions = detail.getArtifact().getPropertiesList().stream()
                .filter(property -> property.getName().equals("vector_dimension")).toList();
        if (dimensions.size() != 1 || !dimensions.get(0).getValue().hasInt64Value()
                || dimensions.get(0).getValue().getInt64Value() <= 0
                || dimensions.get(0).getValue().getInt64Value() > VectorLogicalType.MAX_DIMENSION) {
            throw new IllegalArgumentException("Generated input proof has no exact original vector dimension");
        }
        if (prepared.rows() != detail.getRowCount() || prepared.bytes() != detail.getObjectReadBytes()) {
            throw new IllegalArgumentException("Generated input proof differs from its original artifact extent");
        }
    }

    /** Freeze the single private direct leaf in its canonical plan encoding. */
    public static Plan plan(GeneratedInputWitnessReadDetail detail) {
        requireDetail(detail);
        var envelope = RelationDetailEnvelope.newBuilder().setSchemaVersion(1)
                .setGeneratedInputWitnessRead(detail).build();
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build()).addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().addAllNames(OUTPUT.getNamesList()).setInput(Rel.newBuilder()
                        .setExtensionLeaf(ExtensionLeafRel.newBuilder().setDetail(Any.pack(envelope)))))).build();
    }

    /** Identify the direct private leaf and reject a contradictory canonical plan. */
    public static Optional<GeneratedInputWitnessReadDetail> directLeaf(ByteString encoded) {
        if (encoded.isEmpty()) return Optional.empty();
        try {
            var candidate = Plan.parseFrom(encoded);
            if (candidate.getRelationsCount() != 1 || !candidate.getRelations(0).hasRoot()
                    || !candidate.getRelations(0).getRoot().getInput().hasExtensionLeaf()) {
                return Optional.empty();
            }
            var any = candidate.getRelations(0).getRoot().getInput().getExtensionLeaf().getDetail();
            if (!any.is(RelationDetailEnvelope.class)) return Optional.empty();
            var envelope = any.unpack(RelationDetailEnvelope.class);
            if (!envelope.hasGeneratedInputWitnessRead()) return Optional.empty();
            var detail = envelope.getGeneratedInputWitnessRead();
            if (!plan(detail).equals(candidate)) {
                throw new IllegalArgumentException("Generated input proof requires one canonical direct result leaf");
            }
            return Optional.of(detail);
        } catch (InvalidProtocolBufferException malformed) {
            // Ordinary opaque task plans have their own canonical validation.
            return Optional.empty();
        }
    }
}
