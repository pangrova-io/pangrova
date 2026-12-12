package org.pangrova.worker.maintenance;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.CDataDictionaryProvider;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortInput;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortLayout;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortResources;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;

import java.util.Objects;
import java.util.function.Consumer;

/** Host Arrow suballocation for an already owned compaction stage; never a separate scheduler or ledger. */
final class WorkerCompactionNativeResources implements NativeSortResources, AutoCloseable {
    private final NativeSortBudget budget;
    private final TaskRequest original;
    private final String spillDirectory;
    private final RootAllocator allocator;
    private final NodeMemoryPool node;
    private final MemoryArbitrator arbitrator;
    private boolean inBatch;
    private boolean allocatorClosed;
    private boolean arbitratorReleased;
    private boolean nodeReleased;
    private boolean sortEntered;
    private boolean closingNative;
    private long nativeHandle;
    private NativeTaskStats stats;

    private WorkerCompactionNativeResources(NativeSortBudget budget, TaskRequest original, String spillDirectory,
            RootAllocator allocator, NodeMemoryPool node, MemoryArbitrator arbitrator) {
        this.budget = budget;
        this.original = original;
        this.spillDirectory = spillDirectory;
        this.allocator = allocator;
        this.node = node;
        this.arbitrator = arbitrator;
    }

    static WorkerCompactionNativeResources open(NativeSortBudget budget, TaskRequest original, String spillDirectory,
            NodeMemoryPool node, MemoryArbitrator arbitrator) {
        if (!budget.equals(NativeSortBudget.original(original.getResourceGrant()))) {
            throw new IllegalArgumentException("Native sort must use the exact original Worker reservation");
        }
        Objects.requireNonNull(node, "Installed Worker node memory pool");
        Objects.requireNonNull(arbitrator, "Installed Worker memory arbitrator");
        long bytes = budget.hostArrowBytes();
        long nodeGranted = node.tryReserve(bytes);
        if (nodeGranted != bytes) {
            node.free(nodeGranted);
            throw new IllegalStateException("Compaction host Arrow memory is unavailable from the original node");
        }
        long sharedGranted = 0;
        try {
            // Actual pooled reservation, not a query allocation subject to the stale-query sweeper.
            // Velox growth consumes only its remaining allowance through the existing Native callback.
            sharedGranted = arbitrator.reserve(node, bytes);
            if (sharedGranted != bytes) {
                throw new IllegalStateException("Compaction host Arrow memory is unavailable from the shared budget");
            }
            return new WorkerCompactionNativeResources(budget, original, spillDirectory,
                    new RootAllocator(bytes), node, arbitrator);
        } catch (RuntimeException | Error failure) {
            arbitrator.release(node, sharedGranted);
            node.free(nodeGranted);
            throw failure;
        }
    }

    @Override public NativeSortBudget budget() {
        return budget;
    }

    @Override public void withArrowBatch(Schema schema, Consumer<VectorSchemaRoot> action) {
        Objects.requireNonNull(schema, "Arrow schema");
        Objects.requireNonNull(action, "Arrow batch action");
        enterBatch();
        try (var batch = VectorSchemaRoot.create(schema, allocator)) {
            action.accept(batch);
        } finally {
            leaveBatch();
        }
    }

    private synchronized void enterBatch() {
        if (allocatorClosed || inBatch) {
            throw new IllegalStateException("Compaction Arrow scope is busy or closed");
        }
        inBatch = true;
    }

    private synchronized void leaveBatch() {
        inBatch = false;
    }

    @Override public void sort(NativeSortLayout layout, NativeSortInput input, Consumer<VectorSchemaRoot> output,
            Runnable requireActive) {
        layout.requireWithin(budget);
        Objects.requireNonNull(input, "Original stage input");
        Objects.requireNonNull(output, "Original stage output");
        Objects.requireNonNull(requireActive, "Original stage active check");
        synchronized (this) {
            if (sortEntered || allocatorClosed || inBatch) {
                throw new IllegalStateException("Native compaction sorting scope cannot be reused");
            }
            sortEntered = true;
        }
        if (spillDirectory == null || spillDirectory.isBlank()
                || !java.nio.file.Path.of(spillDirectory).isAbsolute()
                || original.getSerializedSize() > CompactionStageCodec.MAX_CANONICAL_REQUEST_BYTES) {
            throw new IllegalStateException("Native compaction requires its original configured resource scope");
        }
        requireActive.run();
        var callbacks = new SortCallbacks(layout, input, output, requireActive);
        long handle;
        try (var schema = ArrowSchema.allocateNew(allocator)) {
            try {
                Data.exportSchema(allocator, layout.schema(), null, schema);
                handle = nativeCreateSort0(original.toByteArray(), schema.memoryAddress(),
                        spillDirectory.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                        budget, layout, layout.keys().stream().mapToInt(key -> key.ordinal()).toArray(),
                        directions(layout), callbacks);
                if (handle == 0) throw new IllegalStateException("Native compaction returned no actual child");
                synchronized (this) {
                    nativeHandle = handle;
                }
            } finally {
                if (schema.snapshot().release != 0) schema.release();
            }
        }
        try {
            // Run borrows the exact created child; only the lifecycle owner accesses its retained handle.
            captureStats(nativeRunSort0(handle));
        } catch (RuntimeException | Error failure) {
            try {
                joinNative();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        joinNative();
    }

    private static int[] directions(NativeSortLayout layout) {
        return layout.keys().stream().mapToInt(key -> (key.ascending() ? 1 : 0)
                | (key.nullsFirst() ? 2 : 0)).toArray();
    }

    /** Joins the native child before the connector's physical lease or input can be closed. */
    void joinNative() {
        long handle;
        synchronized (this) {
            if (nativeHandle == 0) return;
            if (closingNative) throw new IllegalStateException("Native compaction child close is already entered");
            closingNative = true;
            handle = nativeHandle;
        }
        boolean joined = false;
        try {
            nativeCloseSort0(handle);
            joined = true;
        } finally {
            synchronized (this) {
                if (joined) nativeHandle = 0;
                closingNative = false;
            }
        }
    }

    private final class SortCallbacks {
        private final NativeSortLayout layout;
        private final NativeSortInput input;
        private final Consumer<VectorSchemaRoot> output;
        private final Runnable active;
        private final ConnectorServiceLease.HostContext context = ConnectorServiceLease.captureHostContext();

        private SortCallbacks(NativeSortLayout layout, NativeSortInput input,
                Consumer<VectorSchemaRoot> output, Runnable active) {
            this.layout = layout;
            this.input = input;
            this.output = output;
            this.active = active;
        }

        @SuppressWarnings("unused") // invoked by the original Native child, not a remote endpoint
        private boolean next(long arrayAddress, long schemaAddress) {
            return context.call(() -> {
                active.run();
                boolean[] available = {false};
                withArrowBatch(layout.schema(), batch -> {
                    available[0] = input.next(batch);
                    if (!available[0] && batch.getRowCount() == 0) return;
                    if (!available[0] || batch.getRowCount() <= 0 || batch.getRowCount() > layout.maxBatchRows()) {
                        throw new IllegalStateException("Native compaction input differs from its batch contract");
                    }
                    try (var array = ArrowArray.wrap(arrayAddress); var schema = ArrowSchema.wrap(schemaAddress)) {
                        Data.exportVectorSchemaRoot(allocator, batch, null, array, schema);
                    }
                });
                return available[0];
            });
        }

        @SuppressWarnings("unused") // invoked synchronously while Native retains the original output vector
        private void output(long arrayAddress, long schemaAddress) {
            context.run(() -> {
                active.run();
                enterBatch();
                try (var array = ArrowArray.wrap(arrayAddress);
                     var schema = ArrowSchema.wrap(schemaAddress);
                     var dictionary = new CDataDictionaryProvider();
                     var batch = Data.importVectorSchemaRoot(allocator, array, schema, dictionary)) {
                    if (!batch.getSchema().equals(layout.schema()) || batch.getRowCount() <= 0) {
                        throw new IllegalStateException("Native compaction output differs from its exact typed schema");
                    }
                    output.accept(batch);
                } finally {
                    leaveBatch();
                }
            });
        }

        @SuppressWarnings("unused") // invoked from the source and output of the same admitted task
        private void requireActive() {
            context.run(active);
        }
    }

    private static native long nativeCreateSort0(byte[] original, long schemaAddress, byte[] spillDirectory,
            NativeSortBudget budget, NativeSortLayout layout, int[] keys, int[] directions, SortCallbacks callbacks);

    private void captureStats(byte[] encoded) {
        if (encoded == null || encoded.length == 0) return;
        try {
            var observed = NativeTaskStats.parseFrom(encoded);
            if (observed.getUnknownFields().asMap().isEmpty()) stats = observed;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            // Optional telemetry must not become a publication decision.
            org.slf4j.LoggerFactory.getLogger(WorkerCompactionNativeResources.class)
                    .warn("event=maintenance_native_sort_stats_unavailable", malformed);
        }
    }

    NativeTaskStats statistics() { return stats; }

    private static native byte[] nativeRunSort0(long handle);
    private static native void nativeCloseSort0(long handle);

    @Override public void close() {
        joinNative();
        releaseHost();
    }

    private synchronized void releaseHost() {
        if (!allocatorClosed) {
            if (inBatch || allocator.getAllocatedMemory() != 0 || !allocator.getChildAllocators().isEmpty()) {
                throw new IllegalStateException("Compaction host Arrow resources have not joined");
            }
            allocator.close();
            allocatorClosed = true;
        }
        if (!arbitratorReleased) {
            arbitrator.release(node, budget.hostArrowBytes());
            arbitratorReleased = true;
        }
        if (!nodeReleased) {
            node.free(budget.hostArrowBytes());
            nodeReleased = true;
        }
    }
}
