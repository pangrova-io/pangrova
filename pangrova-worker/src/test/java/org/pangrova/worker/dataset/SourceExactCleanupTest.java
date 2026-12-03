package org.pangrova.worker.dataset;

import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.source.SourceCleanupCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CleanupSourceObjectsRequest;
import org.pangrova.protocol.v2.CleanupSourceObjectsResult;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.PreparedSourceObject;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.protocol.v2.SecurityContext;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real pinned S3 SDK through shared ServiceLoader provider, under the exact Worker cleanup entry. */
class SourceExactCleanupTest {
    @Test
    void onlyOriginalVersionAndBytesCanBeReclaimedAndExactAbsenceIsRequired() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.corruption = true;
            assertThatThrownBy(() -> fixture.execute()).hasMessageContaining("checksum differs");
            assertThat(fixture.calls).containsExactly("GET versionId=winner-version");
            assertThat(fixture.present).isTrue();
            fixture.corruption = false;
            fixture.ignoreDelete = true;
            assertThatThrownBy(() -> fixture.execute()).hasMessageContaining("still present");
            assertThat(fixture.present).isTrue();
            fixture.ignoreDelete = false;
            fixture.missingCode = "NotFound";
            assertThatThrownBy(() -> fixture.execute()).isInstanceOf(RuntimeException.class);
            assertThat(fixture.present).isFalse();
            fixture.missingCode = "NoSuchVersion";
            var result = fixture.execute();
            assertThat(result.getSdkJoined()).isTrue();
            assertThat(result.getExactReceiptSha256()).isEqualTo(fixture.request.getExactReceiptSha256());
            assertThat(result.getDeletedCount()).isOne();
            var proof = SourceCleanupCodec.decodeAbsence(SourceCleanupCodec.decodeExact(fixture.request), result);
            assertThat(proof.observations()).singleElement().satisfies(evidence -> {
                assertThat(evidence.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
                assertThat(evidence.absenceReason()).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_VERSION);
            });
            assertThat(fixture.calls).containsExactly(
                    "GET versionId=winner-version",
                    "GET versionId=winner-version", "DELETE versionId=winner-version", "GET versionId=winner-version",
                    "GET versionId=winner-version", "DELETE versionId=winner-version", "GET versionId=winner-version",
                    "GET versionId=winner-version");
            assertThat(fixture.otherTouched).isFalse();
        }
    }

    @Test
    void exactProviderResultIsNotAnInputEchoOrSubstitutableObservation() throws Exception {
        try (var fixture = new Fixture()) {
            var result = fixture.execute();
            var batch = SourceCleanupCodec.decodeExact(fixture.request);
            var proof = SourceCleanupCodec.decodeAbsence(batch, result);
            assertThat(proof.observations()).singleElement().satisfies(evidence -> {
                assertThat(evidence.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
                assertThat(evidence.revision()).isEqualTo(batch.exactRevisions().get(0));
                assertThat(evidence.checksumSha256()).isEqualTo(fixture.checksum);
            });
            var echoOnly = result.toBuilder().clearExactAbsenceSha256().clearExactAbsences().build();
            assertThatThrownBy(() -> SourceCleanupCodec.decodeAbsence(batch, echoOnly))
                    .hasMessageContaining("Missing exact provider absence");
            var changed = result.toBuilder().setExactAbsences(0, result.getExactAbsences(0).toBuilder()
                    .setObservation(org.pangrova.protocol.v2.SourceExactCleanupAbsence.Observation
                            .OBSERVATION_ALREADY_ABSENT)).build();
            assertThatThrownBy(() -> SourceCleanupCodec.decodeAbsence(batch, changed))
                    .hasMessageContaining("receipt digest");
            var absent = SourceCleanupCodec.decodeAbsence(batch, fixture.execute());
            assertThat(absent.observations().get(0).observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(absent.sha256()).isNotEqualTo(proof.sha256());
        }
    }

    @Test
    void currentOwnerCancellationStopsExistingCleanupWithoutTerminalEvidence() throws Exception {
        try (var fixture = new Fixture()) {
            var cancellation = new CancellationException("owner retired");
            assertThatThrownBy(() -> SourceExactCleanup.execute(fixture.request, fixture.storage, () -> {
                if (!fixture.calls.isEmpty()) throw cancellation;
            })).isSameAs(cancellation);
            assertThat(fixture.calls).containsExactly("GET versionId=winner-version");
            assertThat(fixture.present).isTrue();
            var result = fixture.execute();
            assertThat(result.getSdkJoined()).isTrue();
        }
    }

    @Test
    void incompleteWireAndWrongRouteNeverEnterProvider() throws Exception {
        try (var fixture = new Fixture()) {
            var partial = fixture.request.toBuilder().clearExactReceiptSha256().build();
            assertThatThrownBy(() -> SourceExactCleanup.execute(partial, fixture.storage, () -> {}))
                    .isInstanceOf(IllegalArgumentException.class);
            var wrongRoute = fixture.storage.toBuilder().setS3(fixture.storage.getS3().toBuilder()
                    .setRegion("us-west-1")).build();
            assertThatThrownBy(() -> SourceExactCleanup.execute(fixture.request, wrongRoute, () -> {}))
                    .isInstanceOf(SecurityException.class);
            assertThat(fixture.calls).isEmpty();
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final HttpServer server;
        private final byte[] bytes = "original durable winner".getBytes(StandardCharsets.UTF_8);
        private final String checksum = Sha256Digests.sha256Hex(bytes);
        private final String path = "_pangrova/staged/transaction-" + checksum + ".pb";
        private final List<String> calls = java.util.Collections.synchronizedList(new ArrayList<>());
        private volatile boolean present = true;
        private volatile boolean corruption;
        private volatile boolean ignoreDelete;
        private volatile boolean otherTouched;
        private volatile String missingCode = "NoSuchVersion";
        private final ObjectStoreExecutionBinding storage;
        private final CleanupSourceObjectsRequest request;

        private Fixture() throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                try (exchange) {
                    String method = exchange.getRequestMethod();
                    String query = exchange.getRequestURI().getRawQuery();
                    calls.add(method + " " + query);
                    if (!("versionId=winner-version".equals(query)
                            && ("/bucket/warehouse/table.lance/" + path).equals(exchange.getRequestURI().getPath()))) {
                        otherTouched = true;
                        exchange.sendResponseHeaders(400, -1);
                        return;
                    }
                    if (method.equals("DELETE")) {
                        if (!ignoreDelete) present = false;
                        exchange.sendResponseHeaders(204, -1);
                    } else if (!present) {
                        byte[] error = ("<Error><Code>" + missingCode + "</Code></Error>")
                                .getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(404, error.length);
                        exchange.getResponseBody().write(error);
                    } else {
                        byte[] data = bytes.clone();
                        if (corruption) data[0] ^= 1;
                        exchange.getResponseHeaders().set("x-amz-version-id", "winner-version");
                        exchange.sendResponseHeaders(200, data.length);
                        exchange.getResponseBody().write(data);
                    }
                }
            });
            server.start();
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            String dataset = "s3://bucket/warehouse/table.lance";
            var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                    .setCatalogIncarnationId("fixture").setCatalogRevision(1).build();
            storage = ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setTenantId("tenant")
                    .setWarehouseUri("s3://bucket/warehouse").setS3(S3ExecutionSettings.newBuilder()
                            .setEndpoint(endpoint).setRegion("us-east-1").setPathStyleAccess(true)
                            .setAccessKey("fixture").setSecretKey("fixture-secret")).build();
            var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, dataset,
                    endpoint, "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            var objects = List.of(new SourceObjectPage.ObjectReference(path, bytes.length,
                    SourceObjectPurpose.WINNER_SIDECAR, "winner-version", checksum));
            var revisions = List.of(location.exactRevision(path, "winner-version", bytes.length));
            String scope = location.revisionScopeSha256();
            String fingerprint = "a".repeat(64);
            String cleanupId = "b".repeat(32);
            var batch = new SourceCleanupBatch("execution", fingerprint, cleanupId, dataset, objects,
                    SourceObjectPage.digest(objects), scope, revisions, SourceCleanupBatch.exactDigest(
                            "execution", fingerprint, cleanupId, dataset, scope, objects, revisions));
            var builder = CleanupSourceObjectsRequest.newBuilder().setCatalog(catalog)
                    .setSecurity(SecurityContext.newBuilder().setTenantId("tenant")).setExecutionId("execution")
                    .setCommitFingerprint(fingerprint).setCleanupId(cleanupId).setDatasetUri(dataset)
                    .setObjectsSha256(org.pangrova.protocol.v2.Checksum.newBuilder()
                            .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(batch.sha256())))
                    .addObjects(PreparedSourceObject.newBuilder().setRelativePath(path).setSizeBytes(bytes.length)
                            .setS3VersionId("winner-version").setPurpose(org.pangrova.protocol.v2.SourceObjectPurpose
                                    .SOURCE_OBJECT_PURPOSE_WINNER_SIDECAR));
            SourceCleanupCodec.attachExact(batch, builder);
            request = builder.build();
        }

        private CleanupSourceObjectsResult execute() throws Exception {
            var response = RuntimeCommandResponse.parseFrom(SourceExactCleanup.execute(request, storage, () -> {}));
            assertThat(response.getSuccess()).isTrue();
            return response.getPayload().unpack(CleanupSourceObjectsResult.class);
        }

        @Override public void close() {
            server.stop(0);
        }
    }
}
