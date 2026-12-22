package org.pangrova.testing.integration.e2e.shuffle;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.ShufflePartitionPublication;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.shuffle.ReadBatchResponse;
import org.pangrova.protocol.v2.shuffle.ReadPartitionRequest;
import org.pangrova.protocol.v2.ExchangeInputBinding;
import org.pangrova.protocol.v2.ExternalShuffleInput;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.nativefixture.ActualNativeResultReader;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.protocol.shuffle.codec.CanonicalBatchChunks;
import org.pangrova.worker.exchange.NativeExchangeTransport;
import org.pangrova.shuffle.pangrova.client.RemoteShuffleByteEgress;
import org.pangrova.shuffle.pangrova.client.RemoteShuffleExchangeSource;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Actual durable service → JNI ExchangeNode → Flight. Network faults never synthesize business ACKs. */
@Tag("native-required")
@Tag("native-runtime-owner")
@ResourceLock(ActualNativeTaskFixture.RUNTIME_LOCK)
@ResourceLock(ActualShuffleBackend.CREDENTIAL_LOCK)
class NativeExchangeTransportExternalIntegrationTest extends ContainerTestBase {
    @TempDir Path directory;
    private ActualShuffleService service;
    private ActualNativeTaskFixture nativeRuntime;
    private NativeExchangeTransport transport;

    @BeforeEach void start() throws Exception {
        service = new ActualShuffleService(directory, 4, 2);
        nativeRuntime = new ActualNativeTaskFixture();
        transport = new NativeExchangeTransport(nativeRuntime.executor(), service.clientPool());
    }

    @AfterEach void close() throws Exception {
        if (service != null) service.wire(0).resume.countDown();
        Exception failure = null;
        for (AutoCloseable owner : new AutoCloseable[]{transport, nativeRuntime, service}) {
            if (owner == null) continue;
            try { owner.close(); } catch (Exception cleanup) {
                if (failure == null) failure = cleanup; else failure.addSuppressed(cleanup);
            }
        }
        if (failure != null) throw failure;
    }

    @Test void forwardsVerifiedChunksAndTerminalUsingTaskAttempt() throws Exception {
        verifyOriginalOpaqueChunkBoundary();
        var producer = service.registerProducer();
        int rows = 137_000;
        byte[] actualIpc = ActualExternalShuffleTask.arrowBatch(rows);
        assertThat(actualIpc.length).isGreaterThan(CanonicalBatchChunks.MAX_CHUNK_BYTES);
        publish(producer, actualIpc, rows);
        var request = nativeRuntime.bindWorker(ActualExternalShuffleTask.consumer(producer));
        var binding = service.delegateRead(producer, request);
        long handle = nativeRuntime.createPending(request);
        transport.bindInputs(handle, binding.consumerAttempt(), List.of(input(binding.input())));
        nativeRuntime.startReadable(handle);
        var values = ActualNativeResultReader.count(nativeRuntime, request);
        assertThat(values.rows()).isEqualTo(rows);
        assertThat(values.sum()).isEqualTo((long) rows * (rows - 1) / 2);
        var report = nativeRuntime.awaitFinished(handle);
        assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
        assertThat(report.hasError()).isFalse();
        assertThat(report.getAttempt()).isEqualTo(request.getAttempt());
        assertReadAuthority(request.getAttempt(), binding.readAccess().token());
        transport.releaseInputs(handle);
        var released = TaskReport.parseFrom(nativeRuntime.executor().releaseTask(handle).orElseThrow());
        assertThat(released.getAttempt()).isEqualTo(request.getAttempt());
        assertThat(released.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
        assertThat(released.hasNativeTaskStats()).isTrue();
    }

    @Test void consumesFourCommittedPartitionsWithOneNativeInputAcrossTwoEndpoints() throws Exception {
        var producer = service.registerProducer();
        var attempt = producer.request().getAttempt();
        try (var egress = new RemoteShuffleByteEgress(service.clientPool())) {
            assertThat(egress.installTask(producer.request())).isTrue();
            for (int partition : List.of(0, 2, 3)) {
                int rows = 10 + partition;
                egress.onPartitionBatch(attempt.getQueryOrJobId(), attempt.getTaskId(), partition,
                        rows, ByteBuffer.wrap(ActualExternalShuffleTask.arrowBatch(rows)));
            }
            egress.onTaskCompleted(attempt.getQueryOrJobId(), attempt.getTaskId());
        }
        var receipt = service.finalizeProducer(producer);
        assertThat(receipt.partitions()).hasSize(4);
        assertThat(receipt.partitions().get(1).lastSequence()).isEqualTo(-1);

        long upstreamEpoch = attempt.getPlanEpoch();
        var grouped = readRange(producer, 0, 0, 4, upstreamEpoch + 1);
        assertThat(grouped).hasSize(35);
        for (int endpoint = 0; endpoint < 2; endpoint++) {
            int first = 2 * endpoint;
            assertThat(service.wire(endpoint).requests.stream().map(frame -> frame.message())
                    .filter(ReadPartitionRequest.class::isInstance).map(ReadPartitionRequest.class::cast)
                    .peek(read -> assertThat(read.getConsumerAttempt().getPlanEpoch()).isEqualTo(upstreamEpoch + 1))
                    .map(ReadPartitionRequest::getPartitionId)).containsExactly(first, first + 1);
        }
        var original = new ArrayList<Long>();
        for (int partition = 0; partition < 4; partition++) {
            original.addAll(readRange(producer, partition, partition, partition + 1, upstreamEpoch));
        }
        assertThat(grouped).containsExactlyInAnyOrderElementsOf(original);
        assertThat(grouped.stream().mapToLong(Long::longValue).sum()).isEqualTo(45L + 66L + 78L);
    }

    @Test void resumesCertifiedSubrangeBetweenWholePartitionsInOneNativeInput() throws Exception {
        var producer = service.registerProducer();
        var attempt = producer.request().getAttempt();
        int prefixRows = 1 << 20;
        byte[] prefix = ActualExternalShuffleTask.arrowBatch(prefixRows);
        try (var egress = new RemoteShuffleByteEgress(service.clientPool())) {
            assertThat(egress.installTask(producer.request())).isTrue();
            egress.onPartitionBatch(attempt.getQueryOrJobId(), attempt.getTaskId(), 0,
                    2, ByteBuffer.wrap(ActualExternalShuffleTask.arrowBatch(2)));
            // Fill the first 64 MiB certified interval with reusable valid Arrow batches.
            for (int batch = 0; batch < 8; batch++) {
                egress.onPartitionBatch(attempt.getQueryOrJobId(), attempt.getTaskId(), 1,
                        prefixRows, ByteBuffer.wrap(prefix));
            }
            egress.onPartitionBatch(attempt.getQueryOrJobId(), attempt.getTaskId(), 1,
                    3, ByteBuffer.wrap(ActualExternalShuffleTask.arrowBatch(3)));
            egress.onPartitionBatch(attempt.getQueryOrJobId(), attempt.getTaskId(), 2,
                    4, ByteBuffer.wrap(ActualExternalShuffleTask.arrowBatch(4)));
            egress.onTaskCompleted(attempt.getQueryOrJobId(), attempt.getTaskId());
        }
        var ranges = service.finalizeProducer(producer).partitions().get(1).readRanges();
        assertThat(ranges).hasSize(2);
        var selected = ranges.get(1);
        assertThat(selected.startSequence()).isEqualTo(8);
        assertThat(selected.endSequenceExclusive()).isEqualTo(9);

        var request = nativeRuntime.bindWorker(ActualExternalShuffleTask.consumer(producer, 4));
        var binding = service.delegateRead(producer, request, 0, 3).input().toBuilder()
                .setPublications(1, ShufflePartitionPublication.newBuilder()
                        .setStartSequence(selected.startSequence())
                        .setLastSequence(selected.endSequenceExclusive() - 1)
                        .setTotalBytes(selected.bytes()).setTotalRows(selected.rows())
                        .setManifestSha256(ByteString.copyFrom(HexFormat.of().parseHex(selected.manifestSha256()))))
                .build();
        var wire = service.wire(0);
        wire.unavailableBeforeNextReadTerminal.set(true);
        assertThat(consume(request, input(binding))).containsExactlyInAnyOrder(0L, 1L,
                0L, 1L, 2L, 0L, 1L, 2L, 3L);
        assertThat(wire.unavailableBeforeNextReadTerminal.get()).isFalse();
        var reads = wire.requests.stream().map(ShuffleWireRelay.Frame::message)
                .filter(ReadPartitionRequest.class::isInstance).map(ReadPartitionRequest.class::cast)
                .filter(ReadPartitionRequest::hasReadRange).toList();
        assertThat(reads).hasSize(2);
        var original = reads.get(0);
        assertThat(original.getPartitionId()).isEqualTo(1);
        assertThat(original.getStartSequence()).isEqualTo(8);
        assertThat(original.getReadRange().getEndSequenceExclusive()).isEqualTo(9);
        var resumed = reads.get(1);
        // Transport can fail before the original chunk is consumed. Either safe cursor
        // must preserve the authority and the Native result above must not duplicate rows.
        assertThat(resumed.getStartSequence()).isIn(8L, 9L);
        assertThat(resumed).isEqualTo(original.toBuilder().setStartSequence(resumed.getStartSequence()).build());
    }

    private List<Long> readRange(ActualShuffleService.AdmittedProducer producer,
                                 int taskPartition, int start, int end, long consumerEpoch) throws Exception {
        var base = ActualExternalShuffleTask.consumer(producer, 4);
        var request = nativeRuntime.bindWorker(base.toBuilder().setAttempt(base.getAttempt().toBuilder()
                .setPartitionId(taskPartition).setPlanEpoch(consumerEpoch)).build());
        return consume(request, input(service.delegateRead(producer, request, start, end).input()));
    }

    private List<Long> consume(TaskRequest request, ExchangeInputBinding binding) throws Exception {
        var admitted = request.toBuilder().addExchangeInputs(binding).build();
        org.pangrova.protocol.catalog.CanonicalTaskRequests.validateForAdmission(admitted);
        long handle = nativeRuntime.createPending(admitted);
        transport.bindInputs(handle, admitted.getAttempt(), admitted.getExchangeInputsList());
        nativeRuntime.startReadable(handle);
        var result = ActualNativeResultReader.read(nativeRuntime, admitted);
        assertThat(nativeRuntime.awaitFinished(handle).getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
        transport.releaseInputs(handle);
        assertThat(nativeRuntime.executor().releaseTask(handle)).isPresent();
        return result.values();
    }

    private void verifyOriginalOpaqueChunkBoundary() throws Exception {
        byte[] batch = new byte[CanonicalBatchChunks.MAX_CHUNK_BYTES + 7];
        Arrays.fill(batch, (byte) 7);
        var producer = service.registerProducer();
        publish(producer, batch, 1);
        var consumer = nativeRuntime.bindWorker(ActualExternalShuffleTask.consumer(producer));
        var binding = service.delegateRead(producer, consumer);
        var chunks = new ArrayList<org.pangrova.protocol.v2.BatchChunk>();
        try (var pool = service.clientPool();
             var source = new RemoteShuffleExchangeSource(ActualShuffleService.partitionRead(binding), binding.readAccess(), pool.borrow(binding.selectedEndpoint()))) {
            org.pangrova.protocol.v2.BatchChunk chunk;
            while ((chunk = source.nextVerifiedChunk()) != null) chunks.add(chunk);
            assertThat(source.isFinished()).isTrue();
            assertThat(source.lastCompletedSequence()).isZero();
        }
        assertThat(chunks).extracting(chunk -> chunk.getChunkIndex()).containsExactly(0, 1);
        assertThat(chunks).extracting(chunk -> chunk.getData().size())
                .containsExactly(CanonicalBatchChunks.MAX_CHUNK_BYTES, 7);
        var actualBytes = new java.io.ByteArrayOutputStream();
        for (var chunk : chunks) chunk.getData().writeTo(actualBytes);
        assertThat(actualBytes.toByteArray()).isEqualTo(batch);
        assertReadAuthority(consumer.getAttempt(), binding.readAccess().token());
        // Opaque service payload verifies only the original byte/chunk contract,
        // never Arrow validity or successful Native SQL execution.
    }

    @Test void reportsCorruptionWhenRpcCompletesBeforeTerminal() throws Exception {
        var producer = service.registerProducer();
        publish(producer, ActualExternalShuffleTask.arrowBatch(3), 3);
        service.wire(0).truncateBeforeReadTerminal = true;
        var request = nativeRuntime.bindWorker(ActualExternalShuffleTask.consumer(producer));
        var binding = service.delegateRead(producer, request);
        long handle = nativeRuntime.createPending(request);
        transport.bindInputs(handle, binding.consumerAttempt(), List.of(input(binding.input())));
        nativeRuntime.executor().startTask(handle);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(TaskReport.parseFrom(nativeRuntime.executor().getTaskStatus(handle)).getState())
                        .isEqualTo(TaskState.TASK_STATE_FAILED));
        var report = TaskReport.parseFrom(nativeRuntime.executor().getTaskStatus(handle));
        assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
        assertThat(report.getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE);
        assertThat(report.getAttempt()).isEqualTo(request.getAttempt());
        assertThat(report.getError().getErrorClass()).isEqualTo(ErrorClass.ERROR_CLASS_DATA_CORRUPTION);
        assertThat(report.getError().getCode()).isEqualTo("EXTERNAL_SHUFFLE_CORRUPTION");
        assertThat(report.getError().getRetryable()).isFalse();
        assertThat(report.getError().getFailedComponent()).isEqualTo("external-shuffle-ingress");
        assertThat(report.getError().getMessage()).contains("ended before its terminal frame");
        assertThat(service.wire(0).responses).anySatisfy(frame ->
                assertThat(frame.message() instanceof ReadBatchResponse response && response.hasTerminal()).isTrue());
        transport.releaseInputs(handle);
        var released = TaskReport.parseFrom(nativeRuntime.executor().releaseTask(handle).orElseThrow());
        assertThat(released.getError()).isEqualTo(report.getError());
    }

    @Test void rejectsAuthenticPartitionStreamWhoseManifestDiffersFromCoordinatorReceipt() throws Exception {
        var producer = service.registerProducer();
        publish(producer, ActualExternalShuffleTask.arrowBatch(3), 3);
        var request = nativeRuntime.bindWorker(ActualExternalShuffleTask.consumer(producer));
        var binding = service.delegateRead(producer, request);
        var published = binding.input().getPublications(0);
        var differentDigest = published.getManifestSha256().toByteArray();
        differentDigest[0] ^= 1;
        var mismatched = binding.input().toBuilder().setPublications(0, published.toBuilder()
                .setManifestSha256(com.google.protobuf.ByteString.copyFrom(differentDigest))).build();
        long handle = nativeRuntime.createPending(request);
        transport.bindInputs(handle, binding.consumerAttempt(), List.of(input(mismatched)));
        nativeRuntime.executor().startTask(handle);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            var report = TaskReport.parseFrom(nativeRuntime.executor().getTaskStatus(handle));
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
            assertThat(report.getAttempt()).isEqualTo(request.getAttempt());
            assertThat(report.getError().getErrorClass()).isEqualTo(ErrorClass.ERROR_CLASS_DATA_CORRUPTION);
            assertThat(report.getError().getRetryable()).isFalse();
            assertThat(report.getError().getMessage()).contains("coordinator publication");
        });
        transport.releaseInputs(handle);
        nativeRuntime.executor().releaseTask(handle).orElseThrow();
    }

    @Test void releaseInputsCancelsTheActivePartitionRpc() throws Exception {
        var producer = service.registerProducer();
        publish(producer, ActualExternalShuffleTask.arrowBatch(3), 3);
        service.wire(0).pauseReadOutput = true;
        var request = nativeRuntime.bindWorker(ActualExternalShuffleTask.consumer(producer));
        var binding = service.delegateRead(producer, request);
        long handle = nativeRuntime.createPending(request);
        transport.bindInputs(handle, binding.consumerAttempt(), List.of(input(binding.input())));
        assertThat(service.wire(0).paused.await(5, TimeUnit.SECONDS)).isTrue();
        nativeRuntime.executor().cancelTask(handle);
        transport.releaseInputs(handle);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(service.wire(0).cancelled).contains("ReadPartition"));
        var report = TaskReport.parseFrom(nativeRuntime.executor().getTaskStatus(handle));
        assertThat(report.getAttempt()).isEqualTo(request.getAttempt());
        assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_CANCELLED);
        assertThat(report.hasError()).isFalse(); // Revocation did not inject a false successful EOF or corruption.
        var released = TaskReport.parseFrom(nativeRuntime.executor().releaseTask(handle).orElseThrow());
        assertThat(released.getAttempt()).isEqualTo(request.getAttempt());
        assertThat(released.getState()).isEqualTo(TaskState.TASK_STATE_CANCELLED);
        assertThat(nativeRuntime.executor().releaseTask(handle)).isEmpty();
        assertThat(nativeRuntime.nodePool().getUsedBytes()).isZero();
        assertThat(nativeRuntime.arbitrator().getUsedMemory()).isZero();
    }

    private void publish(ActualShuffleService.AdmittedProducer producer, byte[] payload, long rows) {
        var request = producer.request();
        try (var egress = new RemoteShuffleByteEgress(service.clientPool())) {
            assertThat(egress.installTask(request)).isTrue();
            egress.onPartitionBatch(request.getAttempt().getQueryOrJobId(), request.getAttempt().getTaskId(),
                    0, rows, ByteBuffer.wrap(payload));
            egress.onTaskCompleted(request.getAttempt().getQueryOrJobId(), request.getAttempt().getTaskId());
        }
        var receipt = service.finalizeProducer(producer);
        assertThat(receipt.partitions().get(0).bytes()).isEqualTo(payload.length);
        assertThat(receipt.partitions().get(0).rows()).isEqualTo(rows);
    }

    private void assertReadAuthority(org.pangrova.protocol.v2.TaskAttemptId attempt, byte[] token) {
        assertThat(service.wire(0).requests).anySatisfy(frame -> {
            assertThat(frame.message()).isInstanceOf(ReadPartitionRequest.class);
            var read = (ReadPartitionRequest) frame.message();
            assertThat(read.getConsumerAttempt()).isEqualTo(attempt);
            assertThat(read.getAccessCapability().getToken().toByteArray()).isEqualTo(token);
        });
    }

    private static ExchangeInputBinding input(ExternalShuffleInput binding) {
        return ExchangeInputBinding.newBuilder().setPlanNodeId(ActualExternalShuffleTask.PLAN_NODE)
                .setExchangeId(ActualExternalShuffleTask.EXCHANGE_ID).setExpectedSourcePartitions(1)
                .setNoMoreSources(true)
                .setReadMode(org.pangrova.protocol.v2.ExchangeReadMode.EXCHANGE_READ_MODE_BLOCKING)
                .setExternal(binding).build();
    }
}
