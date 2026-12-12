package org.pangrova.worker.maintenance;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.RootMemoryPool;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Local stage-only fixture; real file I/O and wire round trip, not provider or distributed qualification. */
class WorkerCompactionStageTest {

    @TempDir
    Path root;

    @Test
    void exactWireStageReturnsOnlyAfterItsActualLocalResourcesClose() throws Exception {
        var input = Files.writeString(root.resolve("source"), "one\ntwo\n");
        var output = root.resolve("staged");
        var work = work(input);
        var request = SubmitTaskRequest.decode(SubmitTaskRequest.from(request(work)).encode());
        assertThat(request.taskType()).isEqualTo("COMPACT_STAGE");
        assertThat(CompactionStageCodec.decodeTask(request.taskRequest())).isEqualTo(work);
        var closed = new AtomicBoolean();

        var report = WorkerCompactionStage.executeReport(request.taskRequest(), new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest admission, CompactionStageCodec.Work selected) {
                return admission.equals(request.taskRequest()) && selected.equals(work);
            }
            @Override public Lease open(TaskRequest admission, CompactionStageCodec.Work selected) {
                assertThat(selected).isEqualTo(work);
                return new CompactionWorkerResources.Lease() {
                    @Override public void cancel() { }
                    @Override
                    public void requireActive() {
                        assertThat(closed.get()).isFalse();
                    }


                    @Override
                    public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
                        try {
                            requireActive.run();
                            try (var source = Files.newInputStream(input);
                                    var target = Files.newOutputStream(output)) {
                                source.transferTo(target);
                            }
                            requireActive.run();
                            byte[] bytes = Files.readAllBytes(output);
                            return new CompactionStage.Receipt(attempt.identity(),
                                    Sha256Digests.sha256Hex(bytes), output.toString(), 1, bytes.length);
                        } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                        }
                    }

                    @Override
                    public void close() {
                        closed.set(true);
                    }
                };
            }
        });
        assertThat(closed.get()).isTrue();
        assertThat(report.hasCompactionStageReceipt()).isTrue();
        assertThat(report.getExecutionDrainState()).isEqualTo(
                org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED);
        var receipt = CompactionStageCodec.requireStageReport(request.taskRequest(),
                org.pangrova.protocol.v2.TaskReport.parseFrom(report.toByteArray()));
        assertThat(receipt.identity()).isEqualTo(work.attempt().identity());
        var receiptWire = org.pangrova.protocol.v2.CompactionStageReceipt.parseFrom(
                CompactionStageCodec.encodeReceipt(receipt).toByteArray());
        assertThat(CompactionStageCodec.decodeReceipt(work, receiptWire)).isEqualTo(receipt);
        assertThat(receipt.outputFiles()).isEqualTo(1);
        assertThat(receipt.outputBytes()).isEqualTo(Files.size(input));
        assertThat(Files.readString(input)).isEqualTo(Files.readString(output));
    }

    /**
     * A Worker cancellation must reach the provider stage, not only the host runner thread. A provider
     * that runs its rewrite on its own executor never feels the interrupt, so without the lease hook it
     * would keep producing data files after this Worker certified cancellation.
     */
    @Test
    void cancellationReachesTheProviderLeaseOwningTheRunningStage() throws Exception {
        var input = Files.writeString(root.resolve("cancellation-source"), "one\ntwo\n");
        var work = work(input);
        var request = request(work);
        var enteredStage = new CountDownLatch(1);
        var leaseCancelled = new CountDownLatch(1);
        var stageThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
        var interruptBeforeStop = new java.util.concurrent.atomic.AtomicBoolean();

        var resources = new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest selected, CompactionStageCodec.Work planned) {
                return request.equals(selected) && work.equals(planned);
            }

            @Override public CompactionWorkerResources.Lease open(TaskRequest selected,
                    CompactionStageCodec.Work planned) {
                return new CompactionWorkerResources.Lease() {
                    @Override public void requireActive() { }
                    @Override public void cancel() {
                        if (stageThread.get().isInterrupted()) interruptBeforeStop.set(true);
                        leaseCancelled.countDown();
                    }

                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt,
                            Runnable active) {
                        stageThread.set(Thread.currentThread());
                        enteredStage.countDown();
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                        boolean delivered = false;
                        while (!delivered && System.nanoTime() < deadline) {
                            try {
                                delivered = leaseCancelled.await(100, TimeUnit.MILLISECONDS);
                            } catch (InterruptedException ignored) {
                                if (leaseCancelled.getCount() != 0) interruptBeforeStop.set(true);
                            }
                        }
                        if (!delivered) {
                            throw new IllegalStateException("Provider lease never observed the cancellation");
                        }
                        // The stage refuses to hand back a receipt once it has been cancelled.
                        throw new java.util.concurrent.CancellationException("Provider stage was cancelled");
                    }

                    @Override public void close() { }
                };
            }
        };

        try (var backend = new WorkerCompactionTaskBackend(resources, 1, 1)) {
            long handle = backend.create(request);
            backend.start(handle);
            assertThat(enteredStage.await(10, TimeUnit.SECONDS)).isTrue();
            backend.cancel(handle);
            assertThat(leaseCancelled.await(10, TimeUnit.SECONDS))
                    .as("Worker cancellation reached the provider lease").isTrue();
            assertThat(interruptBeforeStop).as("Provider stop precedes host interrupt").isFalse();
            assertThat(backend.awaitFinished(handle, 10_000)).isTrue();
            var status = org.pangrova.protocol.v2.TaskReport.parseFrom(backend.getTaskStatus(handle));
            assertThat(status.getState()).isEqualTo(org.pangrova.protocol.v2.TaskState.TASK_STATE_CANCELLED);
        }
    }

    @Test
    void shutdownStopsAllAdmittedStagesBeforePropagatingProviderErrors() throws Exception {
        var first = request(work(Files.writeString(root.resolve("shutdown-first"), "first")));
        var second = request(work(Files.writeString(root.resolve("shutdown-second"), "second")));
        var entered = new CountDownLatch(2);
        var finish = new CompletableFuture<Void>();
        var cancellations = new AtomicInteger();
        var leasesClosed = new AtomicInteger();
        var deploymentClosed = new AtomicInteger();
        var primary = new IllegalStateException("First provider stop failed");
        var secondary = new IllegalStateException("Second provider stop failed");
        var resources = new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest request, CompactionStageCodec.Work selected) {
                return first.equals(request) || second.equals(request);
            }

            @Override public Lease open(TaskRequest request, CompactionStageCodec.Work selected) {
                return new Lease() {
                    private final AtomicBoolean cancellationRequested = new AtomicBoolean();

                    @Override public void requireActive() { }

                    @Override public void cancel() {
                        if (cancellationRequested.compareAndSet(false, true)) {
                            throw cancellations.incrementAndGet() == 1 ? primary : secondary;
                        }
                    }

                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
                        entered.countDown();
                        // The provider only exits once its separately owned work has really joined.
                        finish.join();
                        active.run();
                        throw new AssertionError("Shutdown must not produce a stage receipt");
                    }

                    @Override public void close() { leasesClosed.incrementAndGet(); }
                };
            }
        };
        try (var backend = new WorkerCompactionTaskBackend(List.of(resources), 2, 1, () -> {
            assertThat(leasesClosed).hasValue(2);
            deploymentClosed.incrementAndGet();
        })) {
            long firstHandle = backend.create(first);
            long secondHandle = backend.create(second);
            backend.start(firstHandle);
            backend.start(secondHandle);
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                org.assertj.core.api.Assertions.assertThatThrownBy(backend::close).isSameAs(primary);
                assertThat(cancellations).hasValue(2);
                assertThat(primary.getSuppressed()).containsExactly(secondary);
                assertThat(backend.isFinished(firstHandle)).isFalse();
                assertThat(backend.isFinished(secondHandle)).isFalse();
                assertThat(leasesClosed).hasValue(0);
                assertThat(deploymentClosed).hasValue(0);
            } finally {
                finish.complete(null);
            }
            for (var attempt : java.util.Map.of(firstHandle, first, secondHandle, second).entrySet()) {
                assertThat(backend.awaitFinished(attempt.getKey(), 5000)).isTrue();
                var joined = org.pangrova.protocol.task.CanonicalExecutionDrainReports.decode(
                        backend.release(attempt.getKey()).orElseThrow(), attempt.getValue().getAttempt());
                assertThat(joined.getState()).isEqualTo(org.pangrova.protocol.v2.TaskState.TASK_STATE_CANCELLED);
                assertThat(joined.hasCompactionStageReceipt()).isFalse();
            }
            backend.close();
        }
        assertThat(deploymentClosed).hasValue(1);
    }

    @Test
    void workerBackendExecutesActualStageAndRetainsFailedLeaseCloseUntilRealDrain() throws Exception {
        var input = Files.writeString(root.resolve("backend-source"), "one\ntwo\n");
        var output = root.resolve("backend-staged");
        var work = work(input);
        var request = request(work);
        var allowClose = new AtomicBoolean();
        var closeAttempted = new java.util.concurrent.CountDownLatch(1);
        var closed = new AtomicBoolean();
        var resources = new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest selected, CompactionStageCodec.Work planned) {
                return request.equals(selected) && work.equals(planned);
            }
            @Override public CompactionWorkerResources.Lease open(TaskRequest selected, CompactionStageCodec.Work planned) {
                assertThat(selected).isEqualTo(request);
                return new CompactionWorkerResources.Lease() {
                    @Override public void cancel() { }
                    @Override public void requireActive() { assertThat(closed.get()).isFalse(); }
                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable checkpoint) {
                        checkpoint.run();
                        try {
                            Files.copy(input, output);
                            byte[] bytes = Files.readAllBytes(output);
                            checkpoint.run();
                            return new CompactionStage.Receipt(attempt.identity(), Sha256Digests.sha256Hex(bytes),
                                    output.toString(), 1, bytes.length);
                        } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                        }
                    }
                    @Override public void close() {
                        closeAttempted.countDown();
                        if (!allowClose.get()) throw new IllegalStateException("Fixture close not yet joined");
                        closed.set(true);
                    }
                };
            }
        };
        var deploymentCloses = new java.util.concurrent.atomic.AtomicInteger();
        try (var backend = new WorkerCompactionTaskBackend(java.util.List.of(resources), 1, 1, () -> {
            assertThat(closed.get()).isTrue();
            deploymentCloses.incrementAndGet();
        })) {
            assertThat(backend.supportsRequest(request)).isTrue();
            long handle = backend.create(request);
            backend.start(handle);
            assertThat(closeAttempted.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            // A caller timeout cannot retire a stage while its physical lease still fails to close.
            assertThat(backend.awaitFinished(handle, 120)).isFalse();
            assertThat(backend.isFinished(handle)).isFalse();
            assertThat(deploymentCloses).hasValue(0);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> backend.release(handle))
                    .hasMessageContaining("not actually closed");
            allowClose.set(true);
            assertThat(backend.awaitFinished(handle, 5000)).isTrue();
            assertThat(closed.get()).isTrue();
            var stage = org.pangrova.protocol.v2.TaskReport.parseFrom(backend.getTaskStatus(handle));
            var receipt = CompactionStageCodec.requireStageReport(request, stage);
            assertThat(receipt.outputBytes()).isEqualTo(Files.size(input));
            assertThat(stage.getExecutionDrainState()).isEqualTo(
                    org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED);
            assertThat(Files.readString(output)).isEqualTo(Files.readString(input));
            var drain = org.pangrova.protocol.task.CanonicalExecutionDrainReports.decode(
                    backend.release(handle).orElseThrow(), request.getAttempt());
            assertThat(drain.hasCompactionStageReceipt()).isFalse();
            assertThat(drain.getExecutionDrainState()).isEqualTo(
                    org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
            assertThat(backend.release(handle)).isEmpty();
        } finally {
            allowClose.set(true);
        }
        assertThat(deploymentCloses).hasValue(1);
    }

    @Test
    void cancelledQueuedStageReleasesItsSlotForTheNextOrdinaryStage() throws Exception {
        var firstInput = Files.writeString(root.resolve("first-source"), "first");
        var cancelledInput = Files.writeString(root.resolve("queued-source"), "queued");
        var nextInput = Files.writeString(root.resolve("next-source"), "next");
        var firstRequest = request(work(firstInput));
        var cancelledRequest = request(work(cancelledInput));
        var nextRequest = request(work(nextInput));
        var firstEntered = new CountDownLatch(1);
        var finishFirst = new CountDownLatch(1);
        var opened = new AtomicInteger();
        var closed = new AtomicInteger();
        var resources = new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest admission, CompactionStageCodec.Work selected) {
                return selected.equals(CompactionStageCodec.decodeTask(admission));
            }
            @Override public Lease open(TaskRequest admission, CompactionStageCodec.Work selected) {
                opened.incrementAndGet();
                return new Lease() {
                    @Override public void cancel() { }
                    @Override public void requireActive() { }
                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
                        active.run();
                        if (admission.equals(firstRequest)) {
                            firstEntered.countDown();
                            try {
                                assertThat(finishFirst.await(5, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException(interrupted);
                            }
                        }
                        var source = Path.of(selected.attempt().plan().table().location());
                        var target = root.resolve(admission.getAttempt().getQueryOrJobId());
                        try {
                            Files.copy(source, target);
                            active.run();
                            return new CompactionStage.Receipt(attempt.identity(),
                                    Sha256Digests.sha256Hex(Files.readAllBytes(target)), target.toString(),
                                    1, Files.size(target));
                        } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                        }
                    }
                    @Override public void close() { closed.incrementAndGet(); }
                };
            }
        };
        try (var backend = new WorkerCompactionTaskBackend(resources, 1, 1)) {
            long first = backend.create(firstRequest);
            backend.start(first);
            long successor;
            try {
                assertThat(firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
                long queued = backend.create(cancelledRequest);
                backend.start(queued);
                backend.cancel(queued);
                assertThat(backend.awaitFinished(queued, 1000)).isTrue();
                var receipt = org.pangrova.protocol.task.CanonicalExecutionDrainReports.decode(
                        backend.release(queued).orElseThrow(), cancelledRequest.getAttempt());
                assertThat(receipt.getState()).isEqualTo(org.pangrova.protocol.v2.TaskState.TASK_STATE_CANCELLED);
                assertThat(opened).hasValue(1);
                // The original running stage still owns the worker thread.
                // Its cancelled queued successor no longer consumes the exact queue slot.
                successor = backend.create(nextRequest);
                backend.start(successor);
            } finally {
                finishFirst.countDown();
            }
            assertThat(backend.awaitFinished(first, 5000)).isTrue();
            assertThat(backend.awaitFinished(successor, 5000)).isTrue();
            for (var entry : java.util.Map.of(first, firstRequest, successor, nextRequest).entrySet()) {
                var report = org.pangrova.protocol.v2.TaskReport.parseFrom(backend.getTaskStatus(entry.getKey()));
                assertThat(CompactionStageCodec.requireStageReport(entry.getValue(), report).outputBytes())
                        .isPositive();
                assertThat(backend.release(entry.getKey())).isPresent();
            }
        }
        assertThat(opened).hasValue(2);
        assertThat(closed).hasValue(2);
        assertThat(Files.readString(root.resolve(firstRequest.getAttempt().getQueryOrJobId()))).isEqualTo("first");
        assertThat(Files.readString(root.resolve(nextRequest.getAttempt().getQueryOrJobId()))).isEqualTo("next");
        assertThat(root.resolve(cancelledRequest.getAttempt().getQueryOrJobId())).doesNotExist();
    }

    @Test
    void deploymentTransportCloseRetainsItsOwnerUntilActualJoinSucceeds() {
        var closes = new java.util.concurrent.atomic.AtomicInteger();
        var resource = new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
                return false;
            }
            @Override public CompactionWorkerResources.Lease open(TaskRequest request, CompactionStageCodec.Work work) {
                throw new AssertionError("No stage is required");
            }
        };
        try (var backend = new WorkerCompactionTaskBackend(java.util.List.of(resource), 1, 1, () -> {
            if (closes.incrementAndGet() == 1) throw new IllegalStateException("Transport not joined");
        })) {
            org.assertj.core.api.Assertions.assertThatThrownBy(backend::close)
                    .hasMessageContaining("Transport not joined");
            backend.close();
            backend.close();
        }
        assertThat(closes).hasValue(2);
    }

    @Test
    void unqualifiedRequestCannotOpenAnyStageResources() throws Exception {
        var request = request(work(Files.writeString(root.resolve("unsupported-source"), "x")));
        try (var backend = new WorkerCompactionTaskBackend(new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest selected, CompactionStageCodec.Work planned) {
                return false;
            }
            @Override public CompactionWorkerResources.Lease open(TaskRequest selected, CompactionStageCodec.Work planned) {
                throw new AssertionError("Unqualified request cannot open stage resources");
            }
        }, 1, 1)) {
            assertThat(backend.supportsRequest(request)).isFalse();
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> backend.create(request))
                    .hasMessageContaining("No qualified");
        }
    }

    @Test
    void originalWorkerOwnsBoundedHostArrowUntilItsPhysicalStageJoins() throws Exception {
        long arrowBytes = 64 * 1024;
        long veloxBytes = 128 * 1024;
        long spoolBytes = 4096;
        long spillBytes = 8192;
        var budget = new CompactionWorkerResources.NativeSortBudget(
                arrowBytes, veloxBytes, spoolBytes, spillBytes, 1);
        var node = new RootMemoryPool("root", 1024 * 1024).createNodePool("node", 1024 * 1024);
        var memory = new MemoryArbitrator(1024 * 1024, 0);
        var input = Files.writeString(root.resolve("native-scope-source"), "华东\n华西\n");
        var output = root.resolve("native-scope-arrow");
        var work = work(input);
        var original = request(work);
        var request = original.toBuilder().setResourceGrant(original.getResourceGrant().toBuilder()
                .setCompactionNativeSort(budget.toWire()).setNativeMemoryBytes(arrowBytes + veloxBytes)
                .setSpillBytes(spoolBytes + spillBytes)).build();
        var closeAttempted = new CountDownLatch(1);
        var allowClose = new AtomicBoolean();
        var physicalClosed = new AtomicBoolean();
        var schema = new Schema(List.of(new Field("ordinal", FieldType.notNullable(new ArrowType.Int(32, true)),
                null), new Field("region", FieldType.notNullable(new ArrowType.Utf8()), null)));
        var provider = new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest admission, CompactionStageCodec.Work selected) {
                return request.equals(admission) && work.equals(selected);
            }

            @Override public Lease open(TaskRequest admission, CompactionStageCodec.Work selected) {
                return new Lease() {
                    @Override public void cancel() { }
                    @Override public void requireActive() {
                        assertThat(physicalClosed).isFalse();
                    }

                    @Override public Optional<NativeSortBudget> nativeSortBudget() {
                        return Optional.of(budget);
                    }

                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
                        throw new AssertionError("Host-owned Arrow scope must be passed by the original backend");
                    }

                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active,
                            NativeSortResources resources) {
                        assertThat(resources.budget()).isEqualTo(budget);
                        assertThat(node.getUsedBytes()).isEqualTo(arrowBytes);
                        assertThat(memory.getUsedMemory()).isEqualTo(arrowBytes);
                        try {
                            active.run();
                            writeArrowFixture(input, output, schema, resources);
                            active.run();
                            return new CompactionStage.Receipt(attempt.identity(),
                                    Sha256Digests.sha256Hex(Files.readAllBytes(output)), output.toString(),
                                    1, Files.size(output));
                        } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                        }
                    }

                    @Override public void close() {
                        closeAttempted.countDown();
                        assertThat(node.getUsedBytes()).isEqualTo(arrowBytes);
                        if (!allowClose.get()) throw new IllegalStateException("Ordinary fixture is still closing");
                        physicalClosed.set(true);
                    }
                };
            }
        };
        // This proves the real bounded host-Arrow data plane only; no Native sort is simulated.
        try (var backend = new WorkerCompactionTaskBackend(List.of(provider), 1, 1, () -> {},
                () -> memory, () -> node)) {
            long handle = backend.create(request);
            backend.start(handle);
            try {
                assertThat(closeAttempted.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(backend.awaitFinished(handle, 120)).isFalse();
                assertThat(node.getUsedBytes()).isEqualTo(arrowBytes);
                assertThat(memory.getUsedMemory()).isEqualTo(arrowBytes);
            } finally {
                allowClose.set(true);
            }
            assertThat(backend.awaitFinished(handle, 5000)).isTrue();
            assertThat(physicalClosed).isTrue();
            assertThat(node.getUsedBytes()).isZero();
            assertThat(memory.getUsedMemory()).isZero();
            var report = org.pangrova.protocol.v2.TaskReport.parseFrom(backend.getTaskStatus(handle));
            assertThat(CompactionStageCodec.requireStageReport(request, report).outputBytes())
                    .isEqualTo(Files.size(output));
            assertThat(backend.release(handle)).isPresent();
        }
        try (var allocator = new RootAllocator(arrowBytes);
             var reader = new ArrowStreamReader(Files.newInputStream(output), allocator)) {
            assertThat(reader.loadNextBatch()).isTrue();
            var batch = reader.getVectorSchemaRoot();
            assertThat(batch.getSchema()).isEqualTo(schema);
            assertThat(batch.getRowCount()).isEqualTo(2);
            assertThat(((IntVector) batch.getVector(0)).get(1)).isEqualTo(1);
            assertThat(((VarCharVector) batch.getVector(1)).getObject(0).toString()).isEqualTo("华东");
            assertThat(((VarCharVector) batch.getVector(1)).getObject(1).toString()).isEqualTo("华西");
            assertThat(reader.loadNextBatch()).isFalse();
        }
    }

    private static void writeArrowFixture(Path input, Path output, Schema schema,
            CompactionWorkerResources.NativeSortResources resources) throws IOException {
        var rows = Files.readAllLines(input);
        resources.withArrowBatch(schema, batch -> {
            var ids = (IntVector) batch.getVector(0);
            var regions = (VarCharVector) batch.getVector(1);
            for (int i = 0; i < rows.size(); i++) {
                ids.setSafe(i, i);
                regions.setSafe(i, rows.get(i).getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(rows.size());
            try (var target = Files.newOutputStream(output);
                 var writer = new ArrowStreamWriter(batch, null, target)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        });
    }

    private static CompactionStageCodec.Work work(Path source) throws IOException {
        var hash = Sha256Digests.sha256Hex("bounded fixture".getBytes(StandardCharsets.UTF_8));
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, "1");
        var table = new TableIdentity("fixture", "physical-id", source.toString(), hash);
        var plan = new CompactionPlan(run, table, new TableVersionToken("fixture", "1"), hash,
                new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope(hash, hash, OptionalInt.of(0)),
                Sha256Digests.sha256Hex(Files.readAllBytes(source)), source.toString(), 1, Files.size(source), 4096);
        return new CompactionStageCodec.Work(CatalogExecutionBinding.newBuilder()
                .setCatalogName("catalog").setConnectorProvider("fixture")
                .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build(),
                "schema", "table", 0, new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }

    private static TaskRequest request(CompactionStageCodec.Work work) {
        var attempt = TaskAttemptId.newBuilder()
                .setQueryOrJobId(work.attempt().plan().run().runId().toString())
                .setTaskId("compact-stage").setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("leader")
                        .setOwnerIncarnation("incarnation").setFencingToken(1))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId(UUID.randomUUID().toString())
                        .setIncarnationId(UUID.randomUUID().toString()));
        return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setJvmHeapBytes(4096).setObjectStoreReadBytes(4096).setObjectStoreWriteBytes(4096))
                .setDeadlineEpochMs(Instant.now().plusSeconds(600).toEpochMilli())
                .setCompactionStage(CompactionStageCodec.encode(work)).build();
    }
}
