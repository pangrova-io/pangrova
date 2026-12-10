package org.pangrova.protocol.maintenance;

import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Optional;
import java.util.function.Consumer;

/**
 * Trusted Worker resource SPI for one exact distributed compaction request.
 * Implementations own format-native physical execution, exact catalog/storage authority
 * and the admitted resource lease; no provider SDK type crosses this boundary.
 */
@Internal
public interface CompactionWorkerResources {
    /** Positive request-level qualification. Ordinary catalog presence or a kind name is insufficient. */
    boolean supports(TaskRequest request, CompactionStageCodec.Work work);

    /** Opens the exact still-owned stage; this must recheck actual authority before physical work. */
    Lease open(TaskRequest request, CompactionStageCodec.Work work);

    /**
     * A single stage's explicit suballocation, never an independent task or grant.
     * Host Arrow and Velox together remain in the original Native-memory allowance;
     * SDK staging and Velox spill share the original spill allowance.
     */
    record NativeSortBudget(long hostArrowBytes, long veloxMemoryBytes, long sdkSpoolBytes,
            long veloxSpillBytes, int driverSlots) {
        public NativeSortBudget {
            if (hostArrowBytes <= 0 || veloxMemoryBytes <= 0 || sdkSpoolBytes < 0
                    || veloxSpillBytes <= 0 || driverSlots <= 0) {
                throw new IllegalArgumentException("Native compaction sorting requires finite positive resources");
            }
        }

        /** The Worker rechecks the original grant before allocating any child resources. */
        public void requireWithin(StageResourceGrant grant) {
            if (hostArrowBytes > grant.getNativeMemoryBytes()
                    || veloxMemoryBytes > grant.getNativeMemoryBytes() - hostArrowBytes
                    || sdkSpoolBytes > grant.getSpillBytes()
                    || veloxSpillBytes > grant.getSpillBytes() - sdkSpoolBytes
                    || driverSlots > grant.getCpuSlots()) {
                throw new IllegalArgumentException("Native compaction resources exceed the original stage grant");
            }
        }
    }

    /** Borrowed host-controlled Arrow input/output scope; neither a task nor publication authority. */
    interface NativeSortResources {
        NativeSortBudget budget();

        /**
         * Synchronously borrows an exact schema batch from the original host allowance.
         * No vectors, child allocators, or views may survive the callback.
         */
        void withArrowBatch(Schema schema, Consumer<VectorSchemaRoot> action);
    }

    /** Scoped stage-only connector resources. No publication, source deletion or drain claim. */
    interface Lease extends AutoCloseable {
        void requireActive();

        CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive);

        /** Existing SDK-only providers request no Native child resources. */
        default Optional<NativeSortBudget> nativeSortBudget() {
            return Optional.empty();
        }

        /** Only an explicitly qualified format may consume its host-owned Native sorting scope. */
        default CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive,
                NativeSortResources resources) {
            throw new UnsupportedOperationException("This compaction stage has no qualified Native sorting owner");
        }

        /** Actual joined close; failure preserves the original lease for retry. */
        @Override
        void close();
    }
}
