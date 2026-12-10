package org.pangrova.worker.maintenance;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.http.TaskStatusAck;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.worker.execution.CompositeTaskExecutor;
import org.pangrova.worker.execution.NativeTaskExecutor;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.resource.memory.RootMemoryPool;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.tenant.TenantResourceTracker;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.TaskLifecycleMetrics;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.TaskManagerContext;
import org.pangrova.worker.task.TenantExecutionQuotaEnforcer;
import org.pangrova.worker.task.TransportRefs;
import org.pangrova.worker.task.memory.MemoryRefs;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Real independent Worker JVM with the production HTTP, admission, resource, execution,
 * report and drain owners. This JVM-only fixture does not claim Native or table-format qualification.
 */
class IndependentCompactionWorkerHttpTest {
    @TempDir Path directory;
    private static final long NODE_BYTES = 64L * 1024 * 1024;

    @Test
    void exactPreflightNeverOpensResourcesAndActualHttpAdmissionJoinsPhysicalStage() throws Exception {
        Files.writeString(directory.resolve("source-a"), "one\n");
        Files.writeString(directory.resolve("source-b"), "two\n");
        String secret = UUID.randomUUID().toString();
        var reports = new CopyOnWriteArrayList<TaskStatusReport>();
        var collector = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 4);
        collector.createContext("/v1/task/status-report", exchange -> {
            try (exchange) {
                var report = TaskStatusWire.decode(exchange.getRequestBody().readAllBytes());
                reports.add(report);
                var ack = TaskStatusAck.newBuilder().setTaskId(report.taskId()).setSequence(report.reportSequence())
                        .setDirective(TaskStatusAck.Directive.CONTINUE).build().toByteArray();
                exchange.getResponseHeaders().set("Content-Type", TaskStatusWire.MEDIA_TYPE);
                exchange.sendResponseHeaders(200, ack.length);
                exchange.getResponseBody().write(ack);
            }
        });
        collector.start();
        Process worker = start(secret, collector.getAddress().getPort());
        try {
            Path ready = directory.resolve("worker.ready");
            await().atMost(Duration.ofSeconds(30)).until(() -> Files.exists(ready) || !worker.isAlive());
            assertThat(worker.isAlive()).withFailMessage(() -> diagnostic()).isTrue();
            var values = Files.readAllLines(ready);
            String base = "http://127.0.0.1:" + values.get(0) + "/v1/task";
            var identity = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(values.get(1))
                    .setIncarnationId(values.get(2)).build();
            assertThat(Long.parseLong(values.get(3))).isEqualTo(worker.pid());
            assertThat(worker.pid()).isNotEqualTo(ProcessHandle.current().pid());
            var request = request(directory, identity);
            var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            for (int i = 0; i < 2; i++) {
                assertThat(post(client, base + "/compaction-preflight", secret, request.toByteArray()).statusCode())
                        .isEqualTo(204);
            }
            assertThat(Files.exists(directory.resolve("opened"))).isFalse();
            assertThat(Files.exists(directory.resolve("staged"))).isFalse();
            assertThat(reports).isEmpty();
            // The real admitted transport starts the exact already qualified stage.
            var submitted = post(client, base, secret, SubmitTaskRequest.from(request).encode());
            assertThat(submitted.statusCode()).withFailMessage(() -> diagnostic()).isEqualTo(200);
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(reports)
                    .withFailMessage(() -> diagnostic() + "\nReports: " + reports)
                    .anySatisfy(report -> assertThat(report.terminalEvidence()).isNotNull()));
            var stage = reports.stream().filter(report -> report.terminalEvidence() != null
                    && report.terminalEvidence().report().hasCompactionStageReceipt()).findFirst()
                    .orElseThrow(() -> new AssertionError(diagnostic() + "\nReports: " + reports));
            var receipt = CompactionStageCodec.requireStageReport(request, stage.terminalEvidence().report());
            assertThat(receipt.outputFiles()).isOne();
            assertThat(receipt.outputBytes()).isEqualTo(8L);
            assertThat(Files.readString(directory.resolve("staged"))).isEqualTo("one\ntwo\n");
            assertThat(Files.exists(directory.resolve("closed"))).isTrue();
            assertThat(stage.terminalEvidence().report().getExecutionDrainState())
                    .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED);
            // Read only the Worker-produced compact final drain from the exact joined task.
            var seal = CanonicalTaskAdmissionSeals.create(request);
            var release = HttpRequest.newBuilder(URI.create(base + "/" + request.getAttempt().getTaskId()))
                    .header("Content-Type", SubmitTaskRequest.MEDIA_TYPE)
                    .header("X-Internal-Auth", secret).timeout(Duration.ofSeconds(5))
                    .method("DELETE", HttpRequest.BodyPublishers.ofByteArray(seal.toByteArray())).build();
            var drained = client.send(release, HttpResponse.BodyHandlers.ofByteArray());
            assertThat(drained.statusCode()).withFailMessage(() -> diagnostic()).isEqualTo(200);
            var evidence = TaskReport.parseFrom(drained.body());
            assertThat(CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(evidence).getAttempt())
                    .isEqualTo(request.getAttempt());
            assertThat(evidence.getExecutionDrainState())
                    .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
        } finally {
            Files.writeString(directory.resolve("stop"), "stop");
            if (!worker.waitFor(15, TimeUnit.SECONDS)) {
                worker.destroyForcibly();
                worker.waitFor(15, TimeUnit.SECONDS);
            }
            collector.stop(0);
        }
        assertThat(worker.exitValue()).withFailMessage(() -> diagnostic()).isZero();
    }

    private Process start(String secret, int port) throws IOException {
        Path argfile = directory.resolve("worker.args");
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Files.writeString(argfile, "-cp\n\"" + cp.replace("\\", "\\\\").replace("\"", "\\\"") + "\"\n"
                + WorkerProcess.class.getName() + "\n\"" + directory + "\"\n"
                + secret + "\n" + port + "\n");
        return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "@" + argfile).redirectErrorStream(true).redirectOutput(directory.resolve("worker.log").toFile())
                .start();
    }

    private String diagnostic() {
        try {
            return Files.readString(directory.resolve("worker.log"));
        } catch (IOException unavailable) {
            return unavailable.toString();
        }
    }

    private static HttpResponse<byte[]> post(HttpClient client, String url, String secret, byte[] body)
            throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url)).header("Content-Type", SubmitTaskRequest.MEDIA_TYPE)
                .header("X-Internal-Auth", secret).timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofByteArray());
    }

    private static TaskRequest request(Path directory, WorkerExecutionIdentity identity) {
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, "source-1");
        var table = new TableIdentity("fixture", "table", directory.toString(), "schema");
        var plan = new CompactionPlan(run, table, new TableVersionToken("fixture", "source-1"),
                "a".repeat(64), new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope("b".repeat(64), "c".repeat(64),
                OptionalInt.empty()), "d".repeat(64), "two-input-files", 2, 8, 4096);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("fixture")
                .setConnectorProvider("fixture").setCatalogIncarnationId("deployment").setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[] {1})).build();
        var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
        var work = new CompactionStageCodec.Work(catalog, "schema", "table", 0, attempt);
        return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(run.runId().toString())
                        .setTaskId("compact-" + attempt.attemptId()).setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("leader")
                                .setOwnerIncarnation("instance").setFencingToken(1)).setWorkerExecutionIdentity(identity))
                .setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setJvmHeapBytes(4096).setObjectStoreReadBytes(4096).setObjectStoreWriteBytes(4096))
                .setDeadlineEpochMs(Instant.now().plusSeconds(60).toEpochMilli())
                .setCompactionStage(CompactionStageCodec.encode(work)).build();
    }

    /** Independent JVM process reusing the real Worker execution and HTTP transport components. */
    public static final class WorkerProcess {
        private WorkerProcess() {}

        public static void main(String[] args) throws Exception {
            Path directory = Path.of(args[0]);
            String secret = args[1];
            String coordinator = "http://127.0.0.1:" + args[2];
            var node = new RootMemoryPool("compact", NODE_BYTES).createNodePool("compact-worker", NODE_BYTES);
            var tenants = new TenantResourceTracker();
            var arbitrator = new MemoryArbitrator(NODE_BYTES, 0, tenants);
            var resources = new ResourceManager(arbitrator,
                    new ThreadBudgetTracker(8, 4, 2), new SpillManager());
            var incarnation = ProcessIncarnationStore.open(directory.resolve("worker-admission"));
            var backend = new WorkerCompactionTaskBackend(new FileResources(directory, node, arbitrator, tenants),
                    1, 1);
            // Actual Native executor is never entered by this JVM-only compaction test.
            var executor = new CompositeTaskExecutor(new NativeTaskExecutor(), List.of(backend));
            var reporter = new RemoteTaskStatusReporter(coordinator, new NoOpTracingProvider(), new org.pangrova.observability.noop.NoOpMetricsProvider(), secret);
            var manager = new TaskManager(new TaskManagerContext(reporter, executor,
                    new MemoryRefs(resources, node, null), new TransportRefs(null, null, TestExchangeTransport.INSTANCE),
                    Executors.newSingleThreadExecutor()), "compaction-worker", 0.0, incarnation,
                    TaskLifecycleMetrics.disabled());
            manager.setQuotaEnforcer(new TenantExecutionQuotaEnforcer(tenants));
            manager.requireControlEpochHandshake();
            manager.observeControlEpoch(1);
            var server = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(0, "127.0.0.1", 0, secret)
                    .withBindHost("127.0.0.1"), manager, TestExchangeTransport.INSTANCE);
            server.start();
            try {
                var identity = manager.workerExecutionIdentity();
                Path pending = directory.resolve("worker.pending");
                Files.writeString(pending, server.getPort() + "\n" + identity.admissionDomainId()
                        + "\n" + identity.incarnationId() + "\n" + ProcessHandle.current().pid());
                Files.move(pending, directory.resolve("worker.ready"),
                        java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                await().atMost(Duration.ofSeconds(60)).until(() -> Files.exists(directory.resolve("stop")));
            } finally {
                server.stop();
                incarnation.closeAfterDrain(manager::close);
                assertThat(node.getUsedBytes()).isZero();
                assertThat(arbitrator.getUsedMemory()).isZero();
                assertThat(tenants.getMemoryUsage("tenant")).isZero();
                reporter.close();
            }
        }
    }

    /** Local test connector performs real bounded streaming file work under a scoped Worker lease. */
    private record FileResources(Path directory, NodeMemoryPool node, MemoryArbitrator arbitrator,
            TenantResourceTracker tenants) implements CompactionWorkerResources {
        private void requireReserved(TaskRequest request) {
            long grant = request.getResourceGrant().getJvmHeapBytes();
            assertThat(node.getUsedBytes()).isEqualTo(grant);
            assertThat(arbitrator.getUsedMemory()).isEqualTo(grant);
            assertThat(tenants.getMemoryUsage("tenant")).isEqualTo(grant);
        }

        @Override
        public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
            return work.catalog().getCatalogName().equals("fixture")
                    && request.getSecurity().getTenantId().equals("tenant")
                    && work.attempt().plan().table().location().equals(directory.toString())
                    && work.attempt().group().inputReference().equals("two-input-files");
        }

        @Override
        public Lease open(TaskRequest request, CompactionStageCodec.Work work) {
            if (!supports(request, work)) throw new IllegalArgumentException("Unqualified fixture group");
            requireReserved(request);
            try {
                Files.createFile(directory.resolve("opened"));
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            return new Lease() {
                @Override public void cancel() { }
                private boolean closed;
                @Override public void requireActive() {
                    if (closed) throw new IllegalStateException("Fixture stage lease is closed");
                }

                @Override
                public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable checkpoint) {
                    Path output = directory.resolve("staged");
                    try (var sink = Files.newOutputStream(output)) {
                        for (String input : List.of("source-a", "source-b")) {
                            checkpoint.run();
                            try (var source = Files.newInputStream(directory.resolve(input))) {
                                source.transferTo(sink);
                            }
                        }
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                    try {
                        byte[] bytes = Files.readAllBytes(output); // bounded eight-byte test fixture
                        return new CompactionStage.Receipt(attempt.identity(), Sha256Digests.sha256Hex(bytes),
                                output.toString(), 1, bytes.length);
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                }

                @Override public void close() {
                    requireReserved(request);
                    try {
                        Files.createFile(directory.resolve("closed"));
                        closed = true;
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                }
            };
        }
    }
}
