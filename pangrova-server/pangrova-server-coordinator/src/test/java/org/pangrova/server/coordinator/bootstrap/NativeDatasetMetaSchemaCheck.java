package org.pangrova.server.coordinator.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpServer;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintResult;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The default MetaLanceCreation schema callback, with the original registered catalog and the
 * pinned SDK executable.
 */
final class NativeDatasetMetaSchemaCheck {
    private NativeDatasetMetaSchemaCheck() {}

    static void check(Path directory, List<ConnectorTableMetadata.Column> columns)
            throws Exception {
        var expected = fingerprint(directory);
        var peer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var malformed = new AtomicBoolean();
        var successful = new AtomicInteger();
        try (var live = MetaOrdinaryFixture.open(Files.createDirectory(directory.resolve("meta")));
                var client = new NativeDatasetControlClient("schema-peer");
                var wrong = new NativeDatasetControlClient("other-peer")) {
            var descriptor =
                    live.deploy(
                            new CatalogDescriptor(
                                    "lake",
                                    CatalogType.CONNECTOR,
                                    "lance",
                                    CatalogState.ACTIVE,
                                    Map.of(
                                            "warehouse",
                                            "s3://bucket/warehouse",
                                            "native.storage.s3.endpoint",
                                            "https://127.0.0.1:" + peer.getAddress().getPort(),
                                            "native.storage.s3.region",
                                            "us-east-1",
                                            "native.storage.s3.path-style-access",
                                            "true",
                                            "native.storage.s3.tls-enabled",
                                            "true"),
                                    "",
                                    Set.of("tenant")));
            var compiled = NativeDatasetSchemaCompiler.compile(columns);
            var actual =
                    org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(
                            descriptor);
            peer.createContext(
                    "/",
                    exchange -> {
                        try (exchange) {
                            if (!"schema-peer"
                                    .equals(
                                            exchange.getRequestHeaders()
                                                    .getFirst("X-Internal-Auth"))) {
                                exchange.sendResponseHeaders(401, -1);
                                return;
                            }
                            var wire =
                                    RuntimeCommand.parseFrom(
                                            exchange.getRequestBody().readNBytes(1024 * 1024));
                            var observed =
                                    wire.getPayload().unpack(DatasetSchemaFingerprintRequest.class);
                            if (!wire.getProtocol().equals(CanonicalProtocolIdentity.current())
                                    || !actual.equals(observed.getCatalog())
                                    || !compiled.schema().equals(observed.getSchema())
                                    || !compiled.columnTypes().equals(observed.getColumnTypesList())
                                    || observed.getDeadlineEpochMs() <= System.currentTimeMillis()
                                    || !observed.getSecurity().getTenantId().equals("tenant")
                                    || !observed.getSecurity().getPrincipal().equals("alice")) {
                                exchange.sendResponseHeaders(400, -1);
                                return;
                            }
                            var payload =
                                    malformed.get()
                                            ? Any.pack(
                                                    PrepareDistributedWriteResult
                                                            .getDefaultInstance())
                                            : Any.pack(
                                                    DatasetSchemaFingerprintResult.newBuilder()
                                                            .setPhysicalSchemaSha256(
                                                                    Checksum.newBuilder()
                                                                            .setAlgorithm(
                                                                                    Checksum
                                                                                            .Algorithm
                                                                                            .ALGORITHM_SHA256)
                                                                            .setDigest(
                                                                                    ByteString
                                                                                            .copyFrom(
                                                                                                    expected)))
                                                            .build());
                            if (!malformed.get()) successful.incrementAndGet();
                            byte[] out =
                                    RuntimeCommandResponse.newBuilder()
                                            .setSuccess(true)
                                            .setPayload(payload)
                                            .build()
                                            .toByteArray();
                            exchange.sendResponseHeaders(200, out.length);
                            exchange.getResponseBody().write(out);
                        }
                    });
            var session =
                    new ConnectorSession() {
                        public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                            return Optional.empty();
                        }

                        public String getUser() {
                            return "alice";
                        }

                        public Optional<String> getCatalog() {
                            return Optional.of("lake");
                        }

                        public Optional<String> getSchema() {
                            return Optional.of("db");
                        }

                        public Map<String, String> getProperties() {
                            return Map.of("tenant_id", "tenant");
                        }
                    };
            assertThatThrownBy(
                            () ->
                                    WorkerNativeDatasetControl.observeManagedSchema(
                                            descriptor,
                                            session,
                                            columns,
                                            NativeDatasetSchemaProfile.STANDARD,
                                            List.of(),
                                            client,
                                            Instant.now().plusSeconds(4)))
                    .isInstanceOf(NativeDatasetWorkerUnavailableException.class);
            peer.start();
            var worker =
                    TestWorkerInfoBuilder.active(
                            "schema-worker", "127.0.0.1", peer.getAddress().getPort(), 0);
            var id = worker.workerExecutionIdentity();
            live.enroll(
                    new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                            worker.workerId(), id.admissionDomainId(), id.incarnationId()));
            live.requireCurrent(descriptor);
            assertThatThrownBy(
                            () ->
                                    WorkerNativeDatasetControl.observeManagedSchema(
                                            descriptor,
                                            session,
                                            columns,
                                            NativeDatasetSchemaProfile.STANDARD,
                                            List.of(worker),
                                            wrong,
                                            Instant.now().plusSeconds(4)))
                    .isInstanceOf(SecurityException.class);
            malformed.set(true);
            assertThatThrownBy(
                            () ->
                                    WorkerNativeDatasetControl.observeManagedSchema(
                                            descriptor,
                                            session,
                                            columns,
                                            NativeDatasetSchemaProfile.STANDARD,
                                            List.of(worker),
                                            client,
                                            Instant.now().plusSeconds(4)))
                    .isInstanceOf(IllegalArgumentException.class);
            malformed.set(false);
            assertThat(
                            WorkerNativeDatasetControl.observeManagedSchema(
                                    descriptor,
                                    session,
                                    columns,
                                    NativeDatasetSchemaProfile.STANDARD,
                                    List.of(worker),
                                    client,
                                    Instant.now().plusSeconds(4)))
                    .isEqualTo(expected);
            client.close();
            assertThatThrownBy(
                            () ->
                                    WorkerNativeDatasetControl.observeManagedSchema(
                                            descriptor,
                                            session,
                                            columns,
                                            NativeDatasetSchemaProfile.STANDARD,
                                            List.of(worker),
                                            client,
                                            Instant.now().plusSeconds(4)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("closed");
            assertThat(successful.get()).isOne();
            live.requireCurrent(descriptor);
        } finally {
            peer.stop(0);
        }
    }

    /**
     * Same schema bytes the authenticated request names, interpreted by the actual linked Rust SDK.
     */
    static byte[] fingerprint(Path directory) throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        var stream = directory.resolve("lance-id.arrow");
        try (var allocator = new RootAllocator();
                var root = VectorSchemaRoot.create(schema, allocator);
                var output = Files.newOutputStream(stream);
                var writer = new ArrowStreamWriter(root, null, output)) {
            root.allocateNew();
            root.setRowCount(0);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        var tool =
                Path.of(
                        Objects.requireNonNull(
                                System.getProperty("pangrova.lance.fixture.tool"),
                                "Pinned Lance SDK tool required"));
        if (!Files.isExecutable(tool))
            throw new IOException("Pinned Lance SDK tool is not executable");
        var result = directory.resolve("lance-id.sha256");
        var child =
                new ProcessBuilder(
                                tool.toString(),
                                "fingerprint",
                                stream.toString(),
                                result.toString())
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("lance-fingerprint.log").toFile())
                        .start();
        try {
            if (!child.waitFor(30, TimeUnit.SECONDS)
                    || child.exitValue() != 0
                    || Files.size(result) != 32)
                throw new IOException("Pinned Lance SDK fingerprint unavailable");
            return Files.readAllBytes(result);
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }
    }
}
