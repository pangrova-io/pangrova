package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RegisterWorker;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerMemoryPressure;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;

import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Worker registration, exact replay and soft placement through the signed real registry. */
public final class LiveWorkerRegistryAuthority {
    private LiveWorkerRegistryAuthority() {}

    public static void main(String[] args) throws Exception {
        var status = System.out;
        System.setOut(System.err);
        RustMetaServerWorkerRegistryWatchInteropTest.qualifyPlacement(Path.of(args[0]));
        status.println("PASS signed Worker placement");
    }

    static void telemetry(MetaClient worker, MetaRoute route, RegistryDiscovery observer) {
        var member = observer.selected().orElseThrow().members().get("worker-alpha");
        var registration = member.registration().registration();
        assertEquals("worker-alpha.worker.example", registration.getHost());
        assertEquals(8090, registration.getHttpPort());
        var sample = WorkerSoftTelemetry.newBuilder()
                .setMemoryPressure(WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_HIGH)
                .setCpuUtilization(0.85).setInFlightTaskCount(5).setAvailableMemoryBytes(512L << 20)
                .setSampleSequence(1);
        var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10));
        var reported = worker.reportWorkerSoftTelemetry(route, ReportWorkerSoftTelemetryRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route)).setExpected(member.lease().fence().wireFence())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setSample(sample).build());
        assertTrue(reported.hasAccepted(), reported::toString);
        var heartbeat = observer.readWorkerTelemetry(member, deadline).orElseThrow();
        assertEquals("worker-alpha", heartbeat.workerId());
        assertEquals("HIGH", heartbeat.memoryPressure());
        assertEquals(0.85, heartbeat.cpuUtilization(), 0.01);
        assertEquals(5, heartbeat.inFlightTaskCount());
        assertEquals(512L << 20, heartbeat.availableMemoryBytes());
        assertEquals(heartbeat, observer.placementTelemetry(member).orElseThrow());
    }

    static void registerTwice(MetaClient worker, MetaRoute route, WorkerRegistration registration) throws Exception {
        var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10));
        var original = worker.prepareWorkerMutation(route, WorkerMutationRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route))
                .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setRegister(RegisterWorker.newBuilder().setRegistration(registration).setLeaseMillis(60_000))
                .build());
        var together = new CyclicBarrier(2);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> {
                together.await(5, TimeUnit.SECONDS);
                return worker.mutateWorker(route, original);
            });
            together.await(5, TimeUnit.SECONDS);
            var second = worker.mutateWorker(route, original);
            var replay = first.get(10, TimeUnit.SECONDS);
            assertTrue(second.hasReceipt() && second.getReceipt().hasMember(), second::toString);
            assertTrue(replay.hasReceipt(), replay::toString);
            assertEquals(second.getReceipt(), replay.getReceipt());
        } finally {
            executor.shutdownNow();
        }
    }
}
