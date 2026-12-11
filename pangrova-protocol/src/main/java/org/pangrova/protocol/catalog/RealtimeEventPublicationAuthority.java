package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.util.List;
import java.util.Objects;

/** Read-only confirmation of the existing current pending journal and its original VERIFIED event stage cohort. */
@Internal
public interface RealtimeEventPublicationAuthority {
    /** Observes an already admitted exact event target with the same real write authority. */
    void requireObservation(Observation original);

    record Observation(AcceptedSourceSnapshot base, String principal, WriteAuthorizationReceipt authorization) {
        public Observation {
            Objects.requireNonNull(base);
            Objects.requireNonNull(authorization);
            if (principal == null || principal.isBlank()) throw new IllegalArgumentException("Principal required");
        }
    }

    /** No new claim is acquired by this observation. The original current publisher already owns its journal. */
    List<VerifiedStage> requireVerifiedStages(Claim original);

    record Claim(ExecutionAnchor owner, RealtimeCdcEventAllocation allocation,
            DistributedWriteCommitContext context) {
        public Claim {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(allocation);
            Objects.requireNonNull(context);
            if (!owner.executionId().equals(context.executionId())
                    || !allocation.acceptedBase().tenant().equals(context.tenantId())
                    || context.baseSnapshotId() != allocation.acceptedBase().version()
                    || context.cdcSource() == null || context.cdcSource().physicalSource().isEmpty()
                    || context.copyFile() != null) {
                throw new IllegalArgumentException("Realtime publication requires the original current event intent");
            }
        }
    }

    /** An original successful source task has either a typed empty result or exact immutable verified storage. */
    record VerifiedStage(RealtimeEventStageReceipts.PublicationStage stage, long originalObjectReadBytes) {
        public VerifiedStage {
            Objects.requireNonNull(stage);
            if (originalObjectReadBytes <= 0 || originalObjectReadBytes > 256L * 1024 * 1024
                    || (!stage.empty() && stage.revision().sizeBytes() > originalObjectReadBytes)) {
                throw new IllegalArgumentException("Original event stage exceeds its retained object grant");
            }
        }
    }
}
