package org.pangrova.protocol.maintenance;

import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.v2.CompactionNativeSortReservation;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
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

        /** Serialize all five independent allocations into the original task, not a separate grant. */
        public CompactionNativeSortReservation toWire() {
            return CompactionNativeSortReservation.newBuilder().setHostArrowBytes(hostArrowBytes)
                    .setVeloxMemoryBytes(veloxMemoryBytes).setSdkSpoolBytes(sdkSpoolBytes)
                    .setVeloxSpillBytes(veloxSpillBytes).setDriverSlots(driverSlots).build();
        }

        /** Decode the original exact reservation and check the parent resources before stage admission. */
        public static NativeSortBudget original(StageResourceGrant grant) {
            if (!grant.hasCompactionNativeSort()
                    || !grant.getCompactionNativeSort().getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Original known Native sort reservation is required");
            }
            var exact = grant.getCompactionNativeSort();
            var budget = new NativeSortBudget(exact.getHostArrowBytes(), exact.getVeloxMemoryBytes(),
                    exact.getSdkSpoolBytes(), exact.getVeloxSpillBytes(), exact.getDriverSlots());
            budget.requireWithin(grant);
            return budget;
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

    /** Format-owned transformed key ordinals. The original physical ordinal is a separate final tie key. */
    record NativeSortKey(int ordinal, boolean ascending, boolean nullsFirst) {
        public NativeSortKey {
            if (ordinal < 0) throw new IllegalArgumentException("Native sort key ordinal must be nonnegative");
        }
    }

    /** Exact typed input/output layout for one already admitted whole group. */
    record NativeSortLayout(Schema schema, List<NativeSortKey> keys, int stableOrdinal, long expectedRows,
            int maxBatchRows, long maxBatchBytes) {
        public NativeSortLayout {
            Objects.requireNonNull(schema, "Exact Native sort schema");
            keys = List.copyOf(keys);
            if (keys.isEmpty() || stableOrdinal < 0 || stableOrdinal >= schema.getFields().size()
                    || expectedRows < 0 || maxBatchRows <= 0 || maxBatchBytes <= 0) {
                throw new IllegalArgumentException("Invalid Native sort layout");
            }
            var stable = schema.getFields().get(stableOrdinal);
            if (stable.isNullable() || !new ArrowType.Int(64, true).equals(stable.getType())) {
                throw new IllegalArgumentException("Native sorting requires the original required ordinal");
            }
            var seen = new HashSet<Integer>();
            for (var key : keys) {
                if (key.ordinal() >= schema.getFields().size() || key.ordinal() == stableOrdinal
                        || !seen.add(key.ordinal())) {
                    throw new IllegalArgumentException("Invalid Native sort key ordinal");
                }
            }
        }

        public void requireWithin(NativeSortBudget budget) {
            if (maxBatchBytes > budget.hostArrowBytes() || maxBatchBytes > budget.veloxMemoryBytes()) {
                throw new IllegalArgumentException("Native sort batch exceeds its original scoped resources");
            }
        }
    }

    /** Synchronously populates one borrowed host Arrow batch; false means exact EOF. */
    @FunctionalInterface
    interface NativeSortInput {
        boolean next(VectorSchemaRoot batch);
    }

    /** Borrowed host-controlled Arrow input/output scope; neither a task nor publication authority. */
    interface NativeSortResources {
        NativeSortBudget budget();

        /**
         * Synchronously borrows an exact schema batch from the original host allowance.
         * No vectors, child allocators, or views may survive the callback.
         */
        void withArrowBatch(Schema schema, Consumer<VectorSchemaRoot> action);

        /** One actual Native child, joined before the original stage may release its resources. */
        void sort(NativeSortLayout layout, NativeSortInput input, Consumer<VectorSchemaRoot> output,
                Runnable requireActive);
    }

    /** Scoped stage-only connector resources. No publication, source deletion or drain claim. */
    interface Lease extends AutoCloseable {
        void requireActive();

        CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive);

        /** Existing SDK-only providers request no Native child resources. */
        default Optional<NativeSortBudget> nativeSortBudget() {
            return Optional.empty();
        }

        /**
         * Requests cooperative cancellation of the work this lease may still be producing.
         *
         * <p>The Worker calls this before interrupting its runner because interrupting the host thread
         * cannot reach work a provider runs on its own executor: without this entry point a cancelled
         * stage keeps writing data files after the Worker has certified cancellation. Implementations
         * with nothing cooperative left to stop still state that here rather than inheriting silence.</p>
         *
         * <p>Must be idempotent, must not block on provider I/O, and must be safe after
         * {@link #close()}, because a cancellation may arrive while the lease is being retired.</p>
         */
        void cancel();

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
