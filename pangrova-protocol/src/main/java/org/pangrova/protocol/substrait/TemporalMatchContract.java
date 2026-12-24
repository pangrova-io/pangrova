package org.pangrova.protocol.substrait;

import io.substrait.proto.NamedStruct;
import io.substrait.proto.Rel;
import io.substrait.proto.Type;
import org.pangrova.protocol.v2.TemporalMatchDetail;
import org.pangrova.protocol.v2.TemporalMatchMode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Structural boundary of the exact version-one temporal operator. */
public final class TemporalMatchContract {
    public static final int MAX_INPUT_ROWS = 65_536;
    public static final long MAX_INPUT_BYTES = 64L * 1024 * 1024;
    public static final int MAX_GROUP_KEYS = 8;

    private TemporalMatchContract() {}

    static NamedStruct describe(Rel relation, List<NamedStruct> inputs, TemporalMatchDetail detail, boolean v2) {
        if (!relation.hasExtensionMulti() || inputs.size() != 2 || relation.getExtensionMulti().getCommon().hasEmit()) {
            throw invalid("exactly two direct inputs are required");
        }
        if (detail.getPlanNodeId().isBlank() || detail.getPlanNodeId().length() > 128
                || detail.getGroupKeysCount() == 0 || detail.getGroupKeysCount() > MAX_GROUP_KEYS
                || !detail.hasReferenceTimeOrdinal() || !detail.hasObservationTimeOrdinal()
                || !detail.hasObservationSequenceOrdinal() || !detail.hasObservationIdOrdinal()
                || !detail.hasToleranceNs() || detail.getToleranceNs() < 0
                || detail.getMaxInputRows() <= 0 || (!v2 && detail.getMaxInputRows() > MAX_INPUT_ROWS)
                || detail.getMaxInputBytes() <= 0 || (!v2 && detail.getMaxInputBytes() > MAX_INPUT_BYTES)
                || (detail.getMode() != TemporalMatchMode.TEMPORAL_MATCH_MODE_AT_OR_BEFORE
                    && detail.getMode() != TemporalMatchMode.TEMPORAL_MATCH_MODE_NEAREST)) {
            throw invalid("explicit bounded matching parameters are required");
        }

        var reference = SubstraitSchemaFields.fields(inputs.get(0));
        var observations = SubstraitSchemaFields.fields(inputs.get(1));
        var referenceKeys = new HashSet<Integer>();
        var observationKeys = new HashSet<Integer>();
        for (var group : detail.getGroupKeysList()) {
            if (!group.hasReferenceOrdinal() || !group.hasObservationOrdinal()) {
                throw invalid("partition collation must declare both key ordinals");
            }
            requireBigint(reference, group.getReferenceOrdinal(), referenceKeys);
            requireBigint(observations, group.getObservationOrdinal(), observationKeys);
        }
        requireBigint(reference, detail.getReferenceTimeOrdinal(), referenceKeys);
        requireBigint(observations, detail.getObservationTimeOrdinal(), observationKeys);
        requireBigint(observations, detail.getObservationSequenceOrdinal(), observationKeys);
        requireBigint(observations, detail.getObservationIdOrdinal(), observationKeys);

        var output = new ArrayList<>(reference);
        if (detail.getLeftOuter()) {
            for (var field : observations) {
                output.add(new SubstraitSchemaFields.Field(field.name(),
                        SubstraitSchemaFields.withNullability(field.type(), Type.Nullability.NULLABILITY_NULLABLE),
                        field.descendants()));
            }
        } else {
            output.addAll(observations);
        }
        return SubstraitSchemaFields.schema(output);
    }

    private static void requireBigint(List<SubstraitSchemaFields.Field> fields,
            int ordinal, HashSet<Integer> previous) {
        if (ordinal < 0 || ordinal >= fields.size() || !fields.get(ordinal).type().hasI64()
                || !previous.add(ordinal)) {
            throw invalid("partition, time, sequence and ID must be distinct direct BIGINT fields");
        }
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException("Temporal match " + message);
    }
}
