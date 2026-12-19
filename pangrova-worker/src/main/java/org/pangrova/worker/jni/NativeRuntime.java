package org.pangrova.worker.jni;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.worker.function.NativeFunctionCallbacks;
import org.pangrova.worker.function.NativeFunctionDescriptor;
import org.pangrova.worker.jni.enums.NativeRuntimeState;
import org.pangrova.worker.memory.AllocationListener;

/**
 * JNI entry points for the native vectorized execution engine.
 * Bidirectional: Java calls into Native for control-plane operations;
 * Native calls back to Java for memory arbitration ({@link org.pangrova.worker.memory.AllocationListener})
 * and write operations ({@link org.pangrova.worker.write.NativeWriter}).
 *
 * <p>Admission closes before Native starts draining. The original allocation
 * listener stays reachable through a failed drain until shutdown succeeds.</p>
 */
public final class NativeRuntime {

    static {
        NativeLibraryLoader.load();
    }

    private static volatile NativeRuntimeState state = NativeRuntimeState.STOPPED;
    private static AllocationListener activeAllocationListener;
    private static byte[] activeConfigDigest;
    private static boolean processHookInstalled;

    private NativeRuntime() {}

    /** Publishes a ready runtime only after both Native and its JNI listener have initialized. */
    public static void initNativeRuntime(byte[] configProto, AllocationListener allocationListener) {
        java.util.Objects.requireNonNull(allocationListener, "allocationListener");
        byte[] config = configProto.clone();
        byte[] digest = Sha256Digests.sha256().digest(config);
        synchronized (NativeRuntime.class) {
            if (state == NativeRuntimeState.FINALIZED) {
                throw new IllegalStateException("Native process resources have been finalized");
            }
            if (state == NativeRuntimeState.READY) {
                if (activeAllocationListener != allocationListener
                        || !java.util.Arrays.equals(activeConfigDigest, digest)) {
                    throw new IllegalStateException(
                            "Drain Native runtime before replacing its configuration or listener");
                }
                return;
            }
            if (state != NativeRuntimeState.STOPPED) {
                throw new IllegalStateException("Cannot initialize Native runtime in state " + state);
            }
            if (!processHookInstalled) {
                Runtime.getRuntime().addShutdownHook(
                        new Thread(NativeRuntime::finalizeStoppedRuntime, "pangrova-stopped-native-finalizer"));
                processHookInstalled = true;
            }
            state = NativeRuntimeState.STARTING;
        }
        try {
            nativeInitInternal(config, allocationListener);
        } catch (RuntimeException | Error failure) {
            // Initialization can fail after JNI reference creation or after
            // Velox starts but before the Flight runtime becomes available.
            synchronized (NativeRuntime.class) {
                activeAllocationListener = allocationListener;
                state = NativeRuntimeState.DRAINING;
            }
            try {
                drainNativeRuntime();
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        synchronized (NativeRuntime.class) {
            activeAllocationListener = allocationListener;
            activeConfigDigest = digest;
            state = NativeRuntimeState.READY;
        }
    }

    /** Drains without holding the class monitor across callbacks or executor joins. */
    public static void shutdownNativeRuntime() {
        synchronized (NativeRuntime.class) {
            if (state == NativeRuntimeState.STOPPED || state == NativeRuntimeState.FINALIZED) return;
            if (state != NativeRuntimeState.READY && state != NativeRuntimeState.DRAIN_FAILED) {
                throw new IllegalStateException("Cannot shut down Native runtime in state " + state);
            }
            state = NativeRuntimeState.DRAINING;
        }
        drainNativeRuntime();
    }

    private static void drainNativeRuntime() {
        boolean drained = false;
        try {
            nativeShutdownInternal();
            drained = true;
        } finally {
            synchronized (NativeRuntime.class) {
                if (drained) {
                    activeAllocationListener = null;
                    activeConfigDigest = null;
                }
                state = drained ? NativeRuntimeState.STOPPED : NativeRuntimeState.DRAIN_FAILED;
            }
        }
    }

    // Embedded users can drain and restart without owning a WorkerBootstrap.
    // Finalize their idle SDK before C++ static destructors tear down the HTTP
    // factory. A live Worker still owns its ordered drain and finalization.
    private static synchronized void finalizeStoppedRuntime() {
        if (state == NativeRuntimeState.STOPPED) finalizeNativeProcess();
    }

    /** Finalizes process-owned SDK resources after the runtime has shut down. */
    public static synchronized void finalizeNativeProcess() {
        if (state == NativeRuntimeState.FINALIZED) return;
        // Velox owns the ready-state finalization guard and its JNI diagnostic.
        if (state != NativeRuntimeState.STOPPED && state != NativeRuntimeState.READY) {
            throw new IllegalStateException("Cannot finalize Native runtime in state " + state);
        }
        nativeFinalizeProcess();
        state = NativeRuntimeState.FINALIZED;
    }

    /** Reference to the actual runtime's allocation owner; never creates another ledger. */
    public static synchronized AllocationListener activeAllocationListener() {
        requireInitialized();
        return activeAllocationListener;
    }

    /**
     * Returns whether the native runtime is currently initialized.
     */
    public static boolean isInitialized() {
        return state == NativeRuntimeState.READY;
    }

    /**
     * Throws {@link IllegalStateException} if the native runtime is not initialized.
     * Must be called before any native method invocation to prevent SIGSEGV / null
     * dereference on the C++ side when the native runtime manager is not yet set up.
     */
    static void requireInitialized() {
        if (!isInitialized()) {
            throw new IllegalStateException(
                    "Native runtime not initialized. Call NativeRuntime.initNativeRuntime() first.");
        }
    }

    // --- Native lifecycle methods ---
    // Method names MUST match JNI symbols in libpangrova_native.dylib:
    //   Java_org_pangrova_worker_jni_NativeRuntime_nativeInitInternal
    //   Java_org_pangrova_worker_jni_NativeRuntime_nativeShutdownInternal
    private static native void nativeInitInternal(byte[] configProto, AllocationListener allocationListener);
    private static native void nativeShutdownInternal();
    private static native void nativeFinalizeProcess();

    /**
     * P1-7: Triggers native memory pool reclaim (operator MemoryReclaimer spill).
     * Called by the Worker memory spill controller ({@code NativeSpillController#requestSpill})
     * when the Java-side arbitrator denies a native allocation, closing the gap
     * where requestSpill was a no-op signal that never drove actual reclaim.
     *
     * @param targetBytes the amount of memory to attempt to reclaim
     * @return actual bytes freed by operator spill (0 if no reclaim occurred)
     */
    public static native long nativeRequestReclaim(long targetBytes);

    // --- Task management ---
    public static long nativeCreateTaskExecutor(byte[] taskRequestProto) {
        requireInitialized();
        return nativeCreateTaskExecutor0(taskRequestProto);
    }

    public static long nativeCreateTaskExecutorWithTrace(
            byte[] taskRequestProto, String traceId) {
        requireInitialized();
        return nativeCreateTaskExecutorWithTrace0(taskRequestProto, traceId);
    }

    public static long nativeCreateTaskExecutorWithTraceContext(
            byte[] taskRequestProto, String traceId, String spanId) {
        requireInitialized();
        return nativeCreateTaskExecutorWithTraceContext0(taskRequestProto, traceId, spanId);
    }

    /** Process-local control for an already admitted task, never serialized into its request. */
    public static long nativeCreateTaskExecutorWithMultipartControl(
            byte[] taskRequestProto, String traceId, String spanId, NativeMultipartCallbacks callbacks) {
        requireInitialized();
        return nativeCreateTaskExecutorWithMultipartControl0(taskRequestProto, traceId, spanId,
                java.util.Objects.requireNonNull(callbacks, "callbacks"));
    }

    /** Original task-scoped synchronous custody callback, never a network routing credential. */
    public static long nativeCreateTaskExecutorWithOrdinaryFileControl(byte[] taskRequestProto,
            String traceId, String spanId, NativeOrdinaryFileCallbacks callbacks) {
        requireInitialized();
        return nativeCreateTaskExecutorWithOrdinaryFileControl0(taskRequestProto, traceId, spanId,
                java.util.Objects.requireNonNull(callbacks, "callbacks"));
    }

    public static void nativeStartTask(long executorHandle) {
        requireInitialized();
        nativeStartTask0(executorHandle);
    }

    public static void nativeStartTaskWithTrace(
            long executorHandle, String traceId, Runnable onResultReady) {
        requireInitialized();
        nativeStartTaskWithReadiness0(executorHandle, traceId, onResultReady);
    }

    public static void nativeCancelTask(long executorHandle) {
        requireInitialized();
        nativeCancelTask0(executorHandle);
    }

    /** Returns the final canonical task report after joined cleanup, before Native ownership is erased. */
    public static byte[] nativeReleaseExecutor(long executorHandle) {
        requireInitialized();
        return nativeReleaseExecutor0(executorHandle);
    }

    /** Subscribes to the joined result owner for one finished Native executor. */
    public static void nativeWatchResultDrain(long executorHandle, Runnable callback) {
        requireInitialized();
        nativeWatchResultDrain0(executorHandle, callback);
    }

    // Status
    /** Returns the canonical TaskState wire value without collecting task statistics. */
    public static int nativeReadTaskState(long executorHandle, int waitMillis) {
        requireInitialized();
        return nativeReadTaskState0(executorHandle, waitMillis);
    }

    public static byte[] nativeGetTaskStatus(long executorHandle) {
        requireInitialized();
        return nativeGetTaskStatus0(executorHandle);
    }

    public static byte[] nativeGetTaskStats(long executorHandle) {
        requireInitialized();
        return nativeGetTaskStats0(executorHandle);
    }

    // Unified command channel — all control-plane operations route through here.
    // Returns serialized NativeCommandResponse proto bytes.
    // NOTE: executorHandle is the authoritative routing key. The C++ side
    // (dispatchCommandWithHandle) overrides NativeCommand.executor_handle in the
    // proto payload with this JNI parameter to prevent routing mismatches.
    public static byte[] nativeCommand(long executorHandle, byte[] commandProto) {
        requireInitialized();
        return nativeCommand0(executorHandle, commandProto);
    }

    /** Hands a bounded exchange frame to Native as metadata and an independent byte payload. */
    public static byte[] nativePushExchangeChunk(long executorHandle, byte[] metadata, byte[] data) {
        requireInitialized();
        return nativePushExchangeChunk0(executorHandle, metadata, data);
    }

    // Memory snapshot for heartbeat observability.
    // Returns serialized MemorySnapshot proto bytes, or null if native memory reporting is unavailable.
    public static byte[] nativeGetMemorySnapshot() {
        requireInitialized();
        return nativeGetMemorySnapshot0();
    }

    // --- Connector write batch operations ---
    // Serialize columnar data interface pointers into IPC record batch bytes.
    // Used by the connector writer to convert native structs for ConnectorPageSink.
    public static byte[] nativeSerializeBatchFromPointers(long arrowArrayPtr, long arrowSchemaPtr) {
        requireInitialized();
        return nativeSerializeBatchFromPointers0(arrowArrayPtr, arrowSchemaPtr);
    }

    // Extract row count from a native array struct.
    public static int nativeGetBatchRowCount(long arrowArrayPtr) {
        requireInitialized();
        return nativeGetBatchRowCount0(arrowArrayPtr);
    }

    // Extract column count from a native schema struct.
    public static int nativeGetBatchColumnCount(long arrowSchemaPtr) {
        requireInitialized();
        return nativeGetBatchColumnCount0(arrowSchemaPtr);
    }

    // --- Write executor registration ---
    // Registers a Java NativeWriter instance for C++ write tasks to call back into.
    // Must be called after nativeInit and before any WRITE task is dispatched.
    public static void nativeRegisterWriter(Object writer) {
        requireInitialized();
        nativeRegisterWriter0(writer);
    }

    // --- Shuffle ticket HMAC key injection ---
    // Sets the HMAC-SHA256 key(s) for shuffle ticket verification on the native side.
    // Called once during WorkerTaskBootstrap startup after worker registration.
    // Supports dual-key rotation: currentKey is the active signing key,
    // previousKey (may be empty) is accepted during the rotation window.
    // Keys are raw bytes (not base64-encoded).
    /** Installs current and optional previous HMAC keys for native shuffle tickets. */
    public static void nativeSetHmacKey(byte[] currentKey, byte[] previousKey) {
        requireInitialized();
        if (currentKey == null || currentKey.length < 32) {
            throw new IllegalArgumentException(
                    "currentKey must contain at least 32 bytes");
        }
        if (previousKey != null && previousKey.length > 0 && previousKey.length < 32) {
            throw new IllegalArgumentException(
                    "previousKey must be empty or contain at least 32 bytes");
        }
        if (previousKey == null) {
            previousKey = new byte[0];
        }
        nativeSetHmacKey0(currentKey, previousKey);
    }

    // --- Shuffle egress registration ---
    // Registers a Java ShuffleByteEgress instance for C++ shuffle tasks to
    // call back into when committed partition bytes need to cross to the JVM.
    // Must be called after nativeInit and before any JVM-resident shuffle provider
    // is activated (local-spill, object-store, celeborn). The "native" provider
    // does not use this path (bytes stay in C++).
    public static void nativeRegisterEgress(Object egress) {
        requireInitialized();
        nativeRegisterEgress0(egress);
    }

    /**
     * Registers Java scalar functions in the native expression engine.
     * Registration is fail-closed: all descriptors are installed atomically
     * before task execution is allowed to start.
     *
     * @param functionCallbacks callback target retained by the native runtime
     * @param descriptors function signatures to expose to native execution
     */
    public static void nativeRegisterFunctions(
            NativeFunctionCallbacks functionCallbacks,
            java.util.List<NativeFunctionDescriptor> descriptors) {
        requireInitialized();
        if (functionCallbacks == null) {
            throw new IllegalArgumentException("functionCallbacks must not be null");
        }
        if (descriptors == null) {
            throw new IllegalArgumentException("descriptors must not be null");
        }
        byte[][] serializedDescriptors = descriptors.stream()
                .map(NativeFunctionDescriptor::toBytes)
                .toArray(byte[][]::new);
        nativeRegisterFunctions0(functionCallbacks, serializedDescriptors);
    }

    // --- Internal native methods ---
    // JNI symbol names: Java_org_pangrova_worker_jni_NativeRuntime_nativeCreateTaskExecutor etc.
    /** Original admitted ordinary publication; returns only joined official candidate bytes. */
    public static byte[] prepareOrdinaryInitialCandidate(byte[] requestBytes, byte[] proofBytes, byte[] storage) {
        requireInitialized();
        try {
            var request = org.pangrova.protocol.v2.PrepareDistributedWriteRequest.parseFrom(requestBytes);
            var proof = org.pangrova.protocol.http.OriginalOrdinaryPublicationProof.parseFrom(proofBytes);
            var confirmed = org.pangrova.protocol.rest.task.OrdinaryPublicationWire.decodeProof(request, proof);
            int count = proof.getWinnersCount();
            byte[][][] data = new byte[count][][];
            byte[][] transaction = new byte[count][];
            byte[][] attempts = new byte[count][];
            long[] rows = new long[count];
            for (int index = 0; index < count; index++) {
                var winner = proof.getWinners(index);
                data[index] = winner.getDataList().stream().map(com.google.protobuf.MessageLite::toByteArray)
                        .toArray(byte[][]::new);
                transaction[index] = winner.getTransaction().toByteArray();
                attempts[index] = winner.getAttempt().toByteArray();
                rows[index] = winner.getRows();
            }
            byte[][] candidate = nativePrepareOrdinaryInitialCandidate0(requestBytes, storage,
                    data, transaction, attempts, rows, confirmed.publication().timestampMs(),
                    confirmed.publication().rows());
            boolean frozenStage = request.hasFrozenStageProjection();
            boolean mutation = LanceOrdinaryPublication.updatesStableRows(
                    request.getOutputBinding().getLance().getOperation());
            if (candidate == null || (mutation
                    ? frozenStage || candidate.length < 2
                            || candidate.length - 2 > LanceOrdinaryFinalObjects.MAX_REMOVED_DATA_OBJECTS
                    : candidate.length != (frozenStage ? 3 : 2))) {
                throw new IllegalStateException("Original SDK returned no joined candidate");
            }
            var observed = frozenStage ? com.google.protobuf.ByteString.copyFrom(candidate[2])
                    : com.google.protobuf.ByteString.EMPTY;
            if (frozenStage && !java.security.MessageDigest.isEqual(observed.toByteArray(),
                    request.getFrozenStageProjection().getPhysicalProjectionSha256().toByteArray())) {
                throw new IllegalStateException("Original SDK returned a different frozen Stage FILE projection");
            }
            var removedDataPaths = new java.util.ArrayList<String>();
            if (mutation) {
                for (int index = 2; index < candidate.length; index++) {
                    var path = com.google.protobuf.ByteString.copyFrom(candidate[index]);
                    if (!path.isValidUtf8()) {
                        throw new IllegalStateException("Malformed SDK retired DATA path");
                    }
                    removedDataPaths.add(path.toStringUtf8());
                }
            }
            return org.pangrova.protocol.rest.task.OrdinaryPublicationWire.encodeCandidate(
                    candidate[0], candidate[1], confirmed.publication().rows(), observed, removedDataPaths)
                    .toByteArray();
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original ordinary publication proof", malformed);
        }
    }

    private static native byte[][] nativePrepareOrdinaryInitialCandidate0(byte[] request, byte[] storage,
            byte[][][] data, byte[][] transaction, byte[][] attempts, long[] rows, long timestampMs,
            long expectedTotalRows);

    private static native long nativeCreateTaskExecutor0(byte[] taskRequestProto);
    private static native long nativeCreateTaskExecutorWithTrace0(byte[] taskRequestProto, String traceId);
    private static native long nativeCreateTaskExecutorWithTraceContext0(byte[] taskRequestProto, String traceId,
            String spanId);
    private static native long nativeCreateTaskExecutorWithMultipartControl0(
            byte[] taskRequestProto, String traceId, String spanId, NativeMultipartCallbacks callbacks);
    private static native long nativeCreateTaskExecutorWithOrdinaryFileControl0(
            byte[] taskRequestProto, String traceId, String spanId, NativeOrdinaryFileCallbacks callbacks);
    private static native void nativeStartTask0(long executorHandle);
    private static native void nativeStartTaskWithReadiness0(
            long executorHandle, String traceId, Runnable onResultReady);
    private static native void nativeCancelTask0(long executorHandle);
    private static native byte[] nativeReleaseExecutor0(long executorHandle);
    private static native void nativeWatchResultDrain0(long executorHandle, Runnable callback);
    private static native int nativeReadTaskState0(long executorHandle, int waitMillis);

    private static native byte[] nativeGetTaskStatus0(long executorHandle);
    private static native byte[] nativeGetTaskStats0(long executorHandle);
    private static native byte[] nativeCommand0(long executorHandle, byte[] commandProto);
    private static native byte[] nativePushExchangeChunk0(long executorHandle, byte[] metadata, byte[] data);
    private static native byte[] nativeGetMemorySnapshot0();
    private static native byte[] nativeSerializeBatchFromPointers0(long arrowArrayPtr, long arrowSchemaPtr);
    private static native int nativeGetBatchRowCount0(long arrowArrayPtr);
    private static native int nativeGetBatchColumnCount0(long arrowSchemaPtr);
    private static native void nativeRegisterWriter0(Object writer);
    private static native void nativeSetHmacKey0(byte[] currentKey, byte[] previousKey);
    private static native void nativeRegisterEgress0(Object egress);
    private static native void nativeRegisterFunctions0(
            NativeFunctionCallbacks functionCallbacks, byte[][] descriptors);
}
