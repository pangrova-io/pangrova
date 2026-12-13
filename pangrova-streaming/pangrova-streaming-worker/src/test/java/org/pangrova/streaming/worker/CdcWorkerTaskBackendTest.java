package org.pangrova.streaming.worker;

import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.streaming.api.cdc.CdcDecodedRecord;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.CdcBufferBudget;
import org.pangrova.streaming.api.source.CdcSourceFactory;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.cdc.CdcRangeBatchWriter;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.worker.catalog.CatalogResourceResolver;
import org.pangrova.worker.connector.session.TaskConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class CdcWorkerTaskBackendTest {

    private static final String STREAM = "stream-1";
    private static final String TENANT = "tenant-a";
    private static final CdcRecordConverter CONVERTER = new CdcRecordConverter() {
        @Override
        public String formatId() {
            return "fixture";
        }

        @Override
        public CdcDecodedRecord decode(SourceRecord record) {
            byte[] payload = record.value();
            return CdcDecodedRecord.data(java.util.List.of(new CdcEnvelope(CdcOperation.INSERT, "target", null,
                    CdcRow.of(Map.of("payload", new String(payload, StandardCharsets.UTF_8))),
                    java.util.Optional.of(Instant.EPOCH), 0, Map.of())));
        }
    };

    @Test
    void configuredWorkerRoutesAdmittedChannelAndGrantToItsSourceFactory() throws Exception {
        var request = request();
        var actions = new ArrayList<String>();
        var reader = reader();
        var source = new CdcSourceFactory() {
            @Override public String identifier() { return "fixture"; }
            @Override public int apiVersion() { return API_VERSION; }
            @Override public void validate(Map<String, String> properties) {
                assertThat(properties).containsOnlyKeys("channel");
            }
            @Override public void validateTaskSource(String admitted, Map<String, String> properties) {
                assertThat(admitted).isEqualTo(properties.get("channel"));
                actions.add("scope:" + admitted);
            }
            @Override public CdcSourceReader open(String checkpointId, Map<String, String> properties,
                    CdcBufferBudget budget) {
                assertThat(checkpointId).isEqualTo("stream-1:task-1:epoch-1");
                assertThat(budget).isEqualTo(CdcBufferBudget.forJvmHeap(request.getResourceGrant().getJvmHeapBytes()));
                actions.add("open");
                return reader;
            }
        };
        var catalog = new CatalogResourceResolver() {
            @Override public void bindTask(String taskId, TaskRequest actual) {
                assertThat(actual).isSameAs(request);
                actions.add("bind:" + taskId);
            }
            @Override public CatalogResources resolve(String id) {
                return new CatalogResources((tx, session, handle) -> {
                    throw new AssertionError("Opening a source must not write a page");
                }, TaskConnectorSession.from(request.getSecurity(), request.getAttempt(), "catalog", Map.of()),
                        new ConnectorOutputTableHandle() {}, List.of("value"));
            }
            @Override public void releaseTask(String taskId) { actions.add("release:" + taskId); }
        };
        var provider = new ConfiguredCdcWorkerTaskResourcesProvider(new CdcSourceRegistry(List.of(source)),
                new CdcRecordConverterRegistry(List.of(CONVERTER)), catalog, ignored -> Map.of("channel", "orders"));
        try (var resources = provider.open(request)) {
            assertThat(resources.sourceReader()).isSameAs(reader);
        }
        assertThat(actions).containsExactly("scope:orders", "bind:task-1", "open", "release:task-1");
    }

    @Test
    void executesExactRangesAndReturnsTheCanonicalWorkerReceipt() throws Exception {
        List<List<CdcEnvelope>> written = new ArrayList<>();
        CdcWorkerTaskBackend backend = new CdcWorkerTaskBackend(
                request -> new Resources(reader(), envelopes -> {
                    written.add(List.copyOf(envelopes));
                    return List.of(new byte[]{1});
                }), options());
        long handle = backend.create(request());

        backend.start(handle);
        awaitFinished(backend, handle);

        TaskReport report = TaskReport.parseFrom(backend.getTaskStatus(handle));
        assertThat(report.getAttempt()).isEqualTo(request().getAttempt());
        assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
        assertThat(report.getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED);
        assertThat(report.getExecutionDrainState()).isEqualTo(
                ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
        assertThat(report.hasNativeTaskStats()).isFalse();
        var evidence = report.getCdcEventTime();
        assertThat(evidence.getSourceProvider()).isEqualTo(request().getCdcIngest().getSourceProvider());
        assertThat(evidence.getSourceIncarnation()).isEqualTo(request().getCdcIngest().getSourceIncarnation());
        assertThat(evidence.getFormatId()).isEqualTo(CONVERTER.formatId());
        assertThat(evidence.getRangesList()).singleElement().satisfies(range -> {
            assertThat(range.getRange()).isEqualTo(request().getCdcIngest().getRanges(0));
            assertThat(range.getConsumedRecords()).isEqualTo(2);
            assertThat(range.getDecodedEnvelopes()).isEqualTo(2);
            assertThat(range.getMissingEventTimes()).isZero();
            assertThat(range.hasEarliest()).isTrue();
            assertThat(range.hasLatest()).isTrue();
            assertThat(range.getEarliest().getEpochSeconds()).isZero();
        });
        assertThat(backend.getCommitFragments(handle)).containsExactly(new byte[]{1});
        assertThat(written).hasSize(1);
        assertThat(written.get(0)).hasSize(2);
        assertThat(backend.release(handle)).contains(report.toByteArray());
        assertThat(backend.release(handle)).isEmpty();
        backend.close();
    }

    @Test
    void actualWorkerPropagatesItsByteGrantAndStagesOrdinaryLargeRecordsInSeparatePages() throws Exception {
        var payload = "sensor-feature".repeat(6000).getBytes(StandardCharsets.UTF_8);
        var pages = new ArrayList<Integer>();
        var observedBudget = new java.util.concurrent.atomic.AtomicLong();
        var source = new CdcSourceReader() {
            private long next = 10L;
            @Override public Optional<CdcSourceInventory> exactInventory() {
                return Optional.of(new CdcSourceInventory("fixture", "fixture-physical-source",
                        List.of(new CdcSourceInventory.PartitionExtent("orders", 0, 0, 12))));
            }
            @Override public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
                if (next >= 12L) return List.of();
                return List.of(new SourceRecord("orders", 0, next++, new byte[]{1}, payload, 0));
            }
            @Override public List<SourceRecord> pollBatch(int maxRecords, long maxBytes, Duration timeout) {
                observedBudget.set(maxBytes);
                return CdcSourceReader.super.pollBatch(maxRecords, maxBytes, timeout);
            }
            @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
                next = offsets.get(new TopicPartitionOffset("orders", 0));
            }
            @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
                throw new AssertionError("Worker must not acknowledge offsets");
            }
            @Override public void close() { }
        };
        var task = request().toBuilder().setResourceGrant(request().getResourceGrant().toBuilder()
                .setJvmHeapBytes(1_048_576)).build();
        try (var backend = new CdcWorkerTaskBackend(request -> new Resources(source, envelopes -> {
            assertThat(envelopes).singleElement().satisfies(envelope ->
                    assertThat(envelope.after().getString("payload")).hasSize(payload.length));
            pages.add(envelopes.size());
            return List.of(new byte[]{1});
        }), options())) {
            long handle = backend.create(task);
            backend.start(handle);
            awaitFinished(backend, handle);
            var report = TaskReport.parseFrom(backend.release(handle).orElseThrow());
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            assertThat(report.getExecutionDrainState()).isEqualTo(
                    ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
            assertThat(observedBudget.get()).isEqualTo(128 * 1024L);
            assertThat(pages).containsExactly(1, 1);
        }
    }

    @Test
    void workerPreservesOneOrderedSinkAcrossSeparateSourcePolls() throws Exception {
        List<String> visits = new ArrayList<>();
        List<List<String>> chunks = new ArrayList<>();
        CdcRangeBatchWriter staged = new CdcRangeBatchWriter() {
            @Override
            public List<byte[]> writeBatch(List<CdcEnvelope> envelopes) {
                throw new AssertionError("Ordered writer must not enter single-batch staging");
            }

            @Override
            public boolean requiresSingleRange() {
                return true;
            }

            @Override
            public Optional<OrderedRange> openOrderedRange() {
                visits.add("open");
                return Optional.of(new OrderedRange() {
                    @Override
                    public void append(List<CdcEnvelope> envelopes) {
                        visits.add("append");
                        chunks.add(envelopes.stream().map(e -> e.after().getString("payload")).toList());
                    }

                    @Override
                    public List<byte[]> finish() {
                        visits.add("finish");
                        return List.of(new byte[]{1});
                    }

                    @Override
                    public void close() {
                        visits.add("close");
                    }
                });
            }
        };
        try (var backend = new CdcWorkerTaskBackend(request -> new Resources(reader(), staged,
                () -> visits.add("resources-closed")),
                new CdcWorkerTaskOptions(1, Duration.ofMillis(1), Duration.ofSeconds(1)))) {
            long handle = backend.create(request());
            backend.start(handle);
            awaitFinished(backend, handle);
            assertThat(backend.getCommitFragments(handle)).containsExactly(new byte[]{1});
            var report = TaskReport.parseFrom(backend.release(handle).orElseThrow());
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            assertThat(report.getExecutionDrainState()).isEqualTo(
                    ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
            assertThat(chunks).containsExactly(List.of("10"), List.of("11"));
            assertThat(visits).containsExactly("open", "append", "append", "finish", "close", "resources-closed");
        }
    }

    @Test
    void workerPropagatesTheExplicitAppendBatchPolicyAcrossShortPolls() throws Exception {
        List<List<String>> batches = new ArrayList<>();
        CdcRangeBatchWriter staged = new CdcRangeBatchWriter() {
            @Override
            public boolean coalescesShortPolls() {
                return true;
            }

            @Override
            public List<byte[]> writeBatch(List<CdcEnvelope> envelopes) {
                batches.add(envelopes.stream().map(e -> e.after().getString("payload")).toList());
                return List.of(new byte[]{(byte) batches.size()});
            }
        };
        // The source fixture's poll contract is independently bounded. Its two
        // ordinary short polls share one admitted batch rather than two SDK writes.
        var shortPolls = reader(1);
        try (var backend = new CdcWorkerTaskBackend(request -> new Resources(shortPolls, staged), options())) {
            long handle = backend.create(request());
            backend.start(handle);
            awaitFinished(backend, handle);
            assertThat(backend.getCommitFragments(handle)).containsExactly(new byte[]{1});
            var report = TaskReport.parseFrom(backend.release(handle).orElseThrow());
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            assertThat(batches).containsExactly(List.of("10", "11"));
        }
    }

    @Test
    void rejectsSourceOperationOutsideAdmittedWriteScopeBeforeStaging() throws Exception {
        try (var backend = new CdcWorkerTaskBackend(request -> new Resources(reader(), envelopes -> {
            throw new AssertionError("Unauthorized source operation reached the connector sink");
        }), options())) {
            TaskRequest request = request().toBuilder().setCdcIngest(request().getCdcIngest().toBuilder()
                    .clearAllowedOperations()
                    .addAllowedOperations(org.pangrova.protocol.v2.CdcWriteOperation.CDC_WRITE_OPERATION_UPDATE))
                    .build();
            long handle = backend.create(request);
            backend.start(handle);
            awaitFinished(backend, handle);

            TaskReport report = TaskReport.parseFrom(backend.getTaskStatus(handle));
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
            assertThat(report.hasCdcEventTime()).isFalse();
            assertThat(report.getError().getMessage()).isEqualTo("CDC stream is not authorized for INSERT");
            assertThat(backend.getCommitFragments(handle)).isEmpty();
        }
    }

    @Test
    void preservesDeterministicStagingQuotaInTheTerminalDrain() throws Exception {
        try (var backend = new CdcWorkerTaskBackend(request -> new Resources(reader(), envelopes -> {
            throw new org.pangrova.streaming.exception.RealtimeEventBatchTooLargeException();
        }), options())) {
            long handle = backend.create(request());
            backend.start(handle);
            awaitFinished(backend, handle);
            assertThat(backend.getCommitFragments(handle)).isEmpty();
            var report = TaskReport.parseFrom(backend.release(handle).orElseThrow());
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
            assertThat(report.getError().getErrorClass()).isEqualTo(
                    org.pangrova.protocol.v2.ErrorClass.ERROR_CLASS_BUDGET_EXHAUSTED);
            assertThat(report.getError().getCode()).isEqualTo(
                    org.pangrova.common.enums.PangrovaErrorCode.STREAMING_CDC_QUOTA_EXCEEDED.getCode());
            assertThat(report.getError().getFailedComponent()).isEqualTo("worker-cdc");
            assertThat(report.hasCdcEventTime()).isFalse();
        }
    }

    @Test
    void cancellationProducesAnUnsuccessfulNoNativeOwnerReceipt() {
        CdcWorkerTaskBackend backend = new CdcWorkerTaskBackend(
                request -> new Resources(reader(), envelopes -> List.of(new byte[]{1})), options());
        long handle = backend.create(request());

        backend.cancel(handle);

        assertThat(backend.isFinished(handle)).isTrue();
        try {
            TaskReport report = TaskReport.parseFrom(backend.getTaskStatus(handle));
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_CANCELLED);
            assertThat(report.getReportOrigin()).isEqualTo(
                    TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED);
            assertThat(report.getExecutionDrainState()).isEqualTo(
                    ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);
            assertThat(report.hasError()).isTrue();
            assertThat(report.hasCdcEventTime()).isFalse();
            assertThat(report.hasNativeTaskStats()).isFalse();
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new AssertionError(failure);
        }
        backend.close();
    }

    @Test
    void cancellationDoesNotAdvertiseDrainWhileTaskResourcesAreClosing() throws Exception {
        var closing = new java.util.concurrent.CountDownLatch(1);
        var allowClose = new java.util.concurrent.CountDownLatch(1);
        try (var backend = new CdcWorkerTaskBackend(
                request -> new Resources(reader(), envelopes -> List.of(new byte[]{1}), () -> {
                    closing.countDown();
                    boolean interrupted = false;
                    for (;;) {
                        try {
                            allowClose.await();
                            break;
                        } catch (InterruptedException ignored) {
                            interrupted = true;
                        }
                    }
                    if (interrupted) Thread.currentThread().interrupt();
                }), options())) {
            long handle = backend.create(request());
            backend.start(handle);
            try {
                assertThat(closing.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                backend.cancel(handle);
                assertThat(backend.isFinished(handle)).isFalse();
            } finally {
                allowClose.countDown();
            }
            awaitFinished(backend, handle);
            assertThat(TaskReport.parseFrom(backend.release(handle).orElseThrow()).getState())
                    .isEqualTo(TaskState.TASK_STATE_CANCELLED);
        }
    }

    @Test
    void ordinaryDeadlineBeforeResourceOpenReturnsTheExistingDeadlineReceipt() throws Exception {
        var now = new AtomicLong(1_000);
        var opened = new AtomicInteger();
        try (var backend = new CdcWorkerTaskBackend(request -> {
            opened.incrementAndGet();
            return new Resources(reader(), rows -> List.of(new byte[] {1}));
        }, options(), now::get)) {
            long handle = backend.create(request().toBuilder().setDeadlineEpochMs(1_100).build());
            now.set(1_100);
            backend.start(handle);
            awaitFinished(backend, handle);
            assertThat(opened).hasValue(0);
            assertDeadlineReceipt(backend, handle);
        }
    }

    @Test
    void deadlineAtTheNormalDeliveryBoundaryStopsBeforeStagingAndClosesResources() throws Exception {
        var now = new AtomicLong(1_000);
        var writes = new AtomicInteger();
        var closed = new AtomicInteger();
        try (var backend = new CdcWorkerTaskBackend(request -> new Resources(
                reader(1, () -> now.set(1_100)), rows -> {
                    writes.incrementAndGet();
                    return List.of(new byte[] {1});
                }, () -> closed.incrementAndGet()), options(), now::get)) {
            long handle = backend.create(request().toBuilder().setDeadlineEpochMs(1_100).build());
            backend.start(handle);
            awaitFinished(backend, handle);
            assertThat(writes).hasValue(0);
            assertThat(closed).hasValue(1);
            assertDeadlineReceipt(backend, handle);
        }
    }

    @Test
    void deadlineDuringResourceCloseWaitsForActualDrainAndReturnsNoStagedSuccess() throws Exception {
        var now = new AtomicLong(1_000);
        var closing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var backend = new CdcWorkerTaskBackend(request -> new Resources(reader(), rows -> List.of(new byte[] {1}),
                () -> {
                    closing.countDown();
                    release.await();
                }), options(), now::get)) {
            long handle = backend.create(request().toBuilder().setDeadlineEpochMs(1_100).build());
            backend.start(handle);
            try {
                assertThat(closing.await(2, TimeUnit.SECONDS)).isTrue();
                now.set(1_100);
                assertThat(backend.isFinished(handle)).isFalse();
            } finally {
                release.countDown();
            }
            awaitFinished(backend, handle);
            assertDeadlineReceipt(backend, handle);
        }
    }

    private static void assertDeadlineReceipt(CdcWorkerTaskBackend backend, long handle) throws Exception {
        var report = TaskReport.parseFrom(backend.getTaskStatus(handle));
        assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
        assertThat(report.getError().getErrorClass()).isEqualTo(ErrorClass.ERROR_CLASS_DEADLINE);
        assertThat(report.getExecutionDrainState()).isEqualTo(
                ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);
        assertThat(report.hasCdcEventTime()).isFalse();
        assertThat(report.hasNativeTaskStats()).isFalse();
        assertThat(backend.getCommitFragments(handle)).isEmpty();
        assertThat(backend.release(handle)).contains(report.toByteArray());
    }

    @Test
    void resourceOpenFailureProducesAFailedReceipt() throws Exception {
        CdcWorkerTaskBackend backend = new CdcWorkerTaskBackend(
                request -> {
                    throw new IllegalStateException("source credentials rejected");
                }, options());
        long handle = backend.create(request());

        backend.start(handle);
        awaitFinished(backend, handle);

        TaskReport report = TaskReport.parseFrom(backend.getTaskStatus(handle));
        assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
        assertThat(report.getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED);
        assertThat(report.getError().getCode()).isEqualTo("CDC_INGEST_FAILED");
        assertThat(report.getError().getMessage()).contains("credentials rejected");
        backend.close();
    }

    private static void awaitFinished(CdcWorkerTaskBackend backend, long handle) throws Exception {
        var polling = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
        var finished = new java.util.concurrent.CompletableFuture<Void>();
        try {
            polling.scheduleWithFixedDelay(() -> {
                try {
                    if (backend.isFinished(handle)) {
                        finished.complete(null);
                    }
                } catch (RuntimeException | Error failure) {
                    finished.completeExceptionally(failure);
                }
            }, 0, 5, java.util.concurrent.TimeUnit.MILLISECONDS);
            finished.get(2, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            polling.shutdownNow();
            assertThat(polling.awaitTermination(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        }
        assertThat(backend.isFinished(handle)).isTrue();
    }

    private static CdcWorkerTaskOptions options() {
        return new CdcWorkerTaskOptions(10, Duration.ofMillis(1), Duration.ofSeconds(1));
    }

    private static CdcSourceReader reader() {
        return reader(Integer.MAX_VALUE);
    }

    private static CdcSourceReader reader(int perPoll) {
        return reader(perPoll, () -> { });
    }

    private static CdcSourceReader reader(int perPoll, Runnable onPoll) {
        return new CdcSourceReader() {
            @Override
            public Optional<CdcSourceInventory> exactInventory() {
                return Optional.of(new CdcSourceInventory("fixture", "fixture-physical-source",
                        List.of(new CdcSourceInventory.PartitionExtent("orders", 0, 0, 12))));
            }

            private long nextOffset = 10L;

            @Override
            public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
                List<SourceRecord> records = new ArrayList<>();
                while (records.size() < Math.min(maxRecords, perPoll) && nextOffset < 12L) {
                    records.add(new SourceRecord("orders", 0, nextOffset, null,
                            Long.toString(nextOffset).getBytes(StandardCharsets.UTF_8), 0));
                    nextOffset++;
                }
                onPoll.run();
                return List.copyOf(records);
            }

            @Override
            public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
                throw new AssertionError("Worker CDC must not acknowledge source offsets");
            }

            @Override
            public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
            }

            @Override
            public Map<TopicPartitionOffset, Long> endOffsets(
                    Collection<TopicPartitionOffset> partitions) {
                return Map.of(new TopicPartitionOffset("orders", 0), 12L);
            }

            @Override
            public void close() {
            }
        };
    }

    private static TaskRequest request() {
        return TaskRequest.newBuilder()
                .setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder()
                        .setQueryOrJobId("query-1").setTaskId("task-1")
                        .setPlanEpoch(1).setFencingToken(7).setControlEpoch(1))
                .setTaskKind(TaskKind.TASK_KIND_CDC_INGEST)
                .setDeadlineEpochMs(System.currentTimeMillis() + 60_000)
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId("grant").setCpuSlots(1).setJvmHeapBytes(8L * 1024 * 1024))
                .setSecurity(SecurityContext.newBuilder()
                        .setTenantId(TENANT).setPrincipal("test-user"))
                .setCdcIngest(CdcIngestBinding.newBuilder()
                        .setStreamId(STREAM).setTenantId(TENANT)
                        .setSourceOwnershipEpoch("epoch-1")
                .setSourceIncarnation("fixture-physical-source")
                        .setSourceProvider("fixture").setFormatId("fixture")
                        .addAllowedOperations(org.pangrova.protocol.v2.CdcWriteOperation.CDC_WRITE_OPERATION_INSERT)
                        .addRanges(CdcSourceRange.newBuilder()
                                .setTopic("orders").setPartition(0)
                                .setStartOffset(10).setEndOffset(12)))
                .build();
    }

    private record Resources(
            CdcSourceReader reader, CdcRangeBatchWriter writer, InterruptibleClose onClose)
            implements CdcWorkerTaskResources {
        private Resources(CdcSourceReader reader, CdcRangeBatchWriter writer) {
            this(reader, writer, () -> {});
        }
        @Override
        public CdcSourceReader sourceReader() {
            return reader;
        }

        @Override
        public CdcRecordConverter converter() {
            return CONVERTER;
        }

        @Override
        public CdcRangeBatchWriter writer() {
            return writer;
        }

        @Override
        public void close() {
            try {
                onClose.run();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                reader.close();
            }
        }
    }

    @FunctionalInterface
    private interface InterruptibleClose {
        void run() throws InterruptedException;
    }
}
