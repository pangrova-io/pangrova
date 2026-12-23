package org.pangrova.protocol.substrait;

import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Plan;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.ShufflePersistenceMode;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TemporalMatchDetail;

import java.util.ArrayList;
import java.util.List;

/** Version-two ASOF execution admission, distinct from the immutable V1 limits. */
public final class TemporalResourceAdmission {
    private TemporalResourceAdmission() {}

    /**
     * Finds the single typed V2 temporal operation owned by a canonical task plan.
     *
     * @param plan task Substrait plan
     * @return immutable list with no more than one V2 operation
     */
    public static List<TemporalMatchDetail> sections(Plan plan) {
        var result = new ArrayList<TemporalMatchDetail>();
        for (var fragment : plan.getRelationsList()) {
            var root = fragment.hasRoot() ? fragment.getRoot().getInput() : fragment.getRel();
            for (var relation : SubstraitRelationLayout.relations(root)) {
                if (!relation.hasExtensionMulti()) continue;
                if (!relation.getExtensionMulti().getDetail().is(RelationDetailEnvelope.class)) continue;
                try {
                    var detail = relation.getExtensionMulti().getDetail().unpack(RelationDetailEnvelope.class);
                    if (detail.getSchemaVersion() == 2 && detail.hasTemporalMatch()) {
                        result.add(detail.getTemporalMatch());
                    }
                } catch (InvalidProtocolBufferException malformed) {
                    throw new IllegalArgumentException("Malformed canonical temporal extension", malformed);
                }
            }
        }
        if (result.size() > 1) {
            throw new IllegalArgumentException("ASOF V2 task can own only its one original resource-bounded relation");
        }
        return List.copyOf(result);
    }

    /** A per-task input grant must fit its actual native memory + bounded spill pool. */
    public static void requireResources(TemporalMatchDetail detail, StageResourceGrant grant) {
        long bytes = detail.getMaxInputBytes();
        long nativeBytes = grant.getNativeMemoryBytes();
        long spill = grant.getSpillBytes();
        if (detail.getMaxInputRows() <= 0 || bytes <= 0 || nativeBytes <= 0 || spill <= 0
                || (bytes > nativeBytes && bytes - nativeBytes > spill)) {
            throw new IllegalArgumentException("ASOF V2 input exceeds its admitted Native memory and spill grant");
        }
    }

    /** Existing external Shuffle owns the one publication fence, never a direct or local queue. */
    public static void requirePublication(boolean remoteShuffle, boolean localShuffle, boolean completeEdge) {
        if (!remoteShuffle || localShuffle || !completeEdge) {
            throw new IllegalArgumentException("ASOF V2 requires the original complete externally published Shuffle");
        }
    }

    /**
     * Rejects V2 admission without its complete remote publication and original resource grant.
     *
     * @param task original canonical task request
     */
    public static void requireTask(TaskRequest task) {
        if (task.getSubstraitPlan().isEmpty()) return;
        final Plan plan;
        try {
            plan = SubstraitPlanCodec.parse(task.getSubstraitPlan());
        } catch (InvalidProtocolBufferException malformed) {
            // Existing Native parsing is the original authority for malformed/opaque
            // legacy plans. It cannot execute a malformed V2 envelope either.
            return;
        }
        // Only typed V2 tasks opt in; ordinary V1 plans retain their existing validation.
        var sections = sections(plan);
        if (sections.isEmpty()) return;
        var options = task.getExecutionOptions();
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ && task.getTaskKind() != TaskKind.TASK_KIND_SHUFFLE_WRITE
                || !options.hasShuffle() || options.getDirectResultOutput() || options.hasWrite()
                || options.getShuffle().getPersistenceMode()
                        != ShufflePersistenceMode.SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_REMOTE
                || !options.getShuffle().hasExecutionBinding()
                || options.getShuffle().getExecutionBinding().getShuffleId().isBlank()) {
            throw new IllegalArgumentException("ASOF V2 task must produce its exact externally published Shuffle");
        }
        for (var section : sections) requireResources(section, task.getResourceGrant());
    }
}
