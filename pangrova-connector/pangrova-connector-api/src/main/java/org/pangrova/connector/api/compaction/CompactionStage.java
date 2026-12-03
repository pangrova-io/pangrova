package org.pangrova.connector.api.compaction;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Objects;
import java.util.UUID;

/** Exact attempt and metadata-only staging receipt; neither is a catalog publication. */
@Experimental
public final class CompactionStage {

    private CompactionStage() {}

    public record Attempt(CompactionPlan plan, CompactionPlan.Group group, UUID attemptId) {
        public Attempt {
            Objects.requireNonNull(plan, "plan");
            plan.requireGroup(group);
            Objects.requireNonNull(attemptId, "attemptId");
        }

        public Identity identity() {
            return new Identity(plan.identity(), group.ordinal(), group.scope(), group.inputInventorySha256(),
                    attemptId);
        }
    }

    public record Identity(CompactionPlan.Identity plan, long ordinal, CompactionPlan.Scope scope,
            String inputInventorySha256, UUID attemptId) {
        public Identity {
            Objects.requireNonNull(plan, "plan");
            Objects.requireNonNull(scope, "scope");
            Objects.requireNonNull(attemptId, "attemptId");
            Sha256Digests.requireSha256(inputInventorySha256, "input inventory");
            if (ordinal < 0) throw new IllegalArgumentException("Invalid compaction group ordinal");
        }
    }

    /**
     * Actual output inventory and counts from one isolated attempt. A receipt reference must resolve to
     * immutable format-specific evidence, including explicit zero-output coverage when applicable.
     */
    public record Receipt(Identity identity, String outputInventorySha256, String receiptReference,
            int outputFiles, long outputBytes) {
        public Receipt {
            Objects.requireNonNull(identity, "attempt identity");
            Sha256Digests.requireSha256(outputInventorySha256, "output inventory");
            CompactionPlan.referenceBytes(receiptReference, "receipt reference");
            if (outputFiles < 0 || outputBytes < 0 || (outputFiles == 0 && outputBytes != 0)) {
                throw new IllegalArgumentException("Invalid compaction output inventory");
            }
        }
    }
}
