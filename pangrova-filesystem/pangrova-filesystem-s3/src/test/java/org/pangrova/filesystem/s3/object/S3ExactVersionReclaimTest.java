package org.pangrova.filesystem.s3.object;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3ExactVersionReclaimTest {
    @Test
    void verifiesExactOldVersionAndNeverDeletesCurrentReplacement() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.scopedAccessor().reclaimRevision(fixture.location,
                    fixture.location.exactRevision("data", "old-version", fixture.data.length),
                    Sha256Digests.sha256Hex(fixture.data));
            assertThat(fixture.calls).containsExactly("GET versionId=old-version", "DELETE versionId=old-version",
                    "GET versionId=old-version");
            assertThat(fixture.oldExists).isFalse();
            assertThat(fixture.replacementExists).isTrue();
            fixture.scopedAccessor().reclaimRevision(fixture.location,
                    fixture.location.exactRevision("data", "old-version", fixture.data.length),
                    Sha256Digests.sha256Hex(fixture.data));
            assertThat(fixture.calls).hasSize(4);
            assertThat(fixture.calls.get(3)).isEqualTo("GET versionId=old-version");
        }
    }

    @Test
    void returnsActualExplicitExactAbsenceAfterDeleteAndRetry() throws Exception {
        try (var fixture = new Fixture()) {
            var accessor = fixture.scopedAccessor();
            var revision = fixture.location.exactRevision("data", "old-version", fixture.data.length);
            String checksum = Sha256Digests.sha256Hex(fixture.data);
            var first = accessor.reclaimRevisionWithEvidence(fixture.location, revision, checksum);
            assertThat(first.revision()).isEqualTo(revision);
            assertThat(first.checksumSha256()).isEqualTo(checksum);
            assertThat(first.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            assertThat(first.absenceReason()).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_VERSION);
            fixture.missingCode = "NoSuchKey";
            var retry = accessor.reclaimRevisionWithEvidence(fixture.location, revision, checksum);
            assertThat(retry.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(retry.absenceReason()).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_KEY);
            assertThat(fixture.calls).containsExactly("GET versionId=old-version", "DELETE versionId=old-version",
                    "GET versionId=old-version", "GET versionId=old-version");
            assertThat(fixture.replacementExists).isTrue();
        }
    }

    @Test
    void pendingRetirementOnlyObservesTheOriginalNeverReissuesDelete() throws Exception {
        try (var fixture = new Fixture()) {
            var accessor = fixture.scopedAccessor();
            var original = fixture.location.exactRevision("data", "old-version", fixture.data.length);
            String digest = Sha256Digests.sha256Hex(fixture.data);
            assertThat(accessor.observeRevisionAbsence(fixture.location, original, digest, () -> {})).isEmpty();
            assertThatThrownBy(() -> accessor.observeRevisionAbsence(fixture.location, original,
                    "a".repeat(64), () -> {})).hasMessageContaining("checksum differs");
            assertThat(fixture.oldExists).isTrue();

            fixture.oldExists = false;
            var proof = accessor.observeRevisionAbsence(fixture.location, original, digest, () -> {}).orElseThrow();
            assertThat(proof.revision()).isEqualTo(original);
            assertThat(proof.checksumSha256()).isEqualTo(digest);
            assertThat(proof.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(proof.absenceReason()).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_VERSION);
            assertThat(fixture.calls).hasSize(3).containsOnly("GET versionId=old-version");
            assertThat(fixture.replacementExists).isTrue();
        }
    }

    @Test
    void pendingRetirementRejectsUnknownAbsenceAndOwnerLossAfterGet() throws Exception {
        try (var fixture = new Fixture()) {
            var accessor = fixture.scopedAccessor();
            var original = fixture.location.exactRevision("data", "old-version", fixture.data.length);
            String digest = Sha256Digests.sha256Hex(fixture.data);
            fixture.oldExists = false;
            fixture.missingCode = "NoSuchBucket";
            assertThatThrownBy(() -> accessor.observeRevisionAbsence(fixture.location, original, digest, () -> {}))
                    .isInstanceOf(RuntimeException.class);
            fixture.missingCode = "NoSuchVersion";
            fixture.deleteMarker = true;
            assertThatThrownBy(() -> accessor.observeRevisionAbsence(fixture.location, original, digest, () -> {}))
                    .isInstanceOf(RuntimeException.class);
            fixture.deleteMarker = false;
            assertThatThrownBy(() -> accessor.observeRevisionAbsence(fixture.location, original, digest, () -> {
                if (fixture.calls.size() > 2) throw new IllegalStateException("retired owner");
            })).hasMessage("retired owner");
            assertThat(fixture.calls).hasSize(3).containsOnly("GET versionId=old-version");
        }
    }

    @Test
    void checksumMismatchAndMissingReceiptNeverDelete() throws Exception {
        try (var fixture = new Fixture()) {
            assertThatThrownBy(() -> fixture.scopedAccessor().reclaimRevision(fixture.location,
                    fixture.location.exactRevision("data", "old-version", fixture.data.length), "a".repeat(64)))
                    .hasMessageContaining("checksum differs");
            assertThatThrownBy(() -> fixture.scopedAccessor().reclaimRevision(fixture.location,
                    fixture.location.exactRevision("data", "null", fixture.data.length),
                    Sha256Digests.sha256Hex(fixture.data))).isInstanceOf(RuntimeException.class);
            assertThat(fixture.calls).containsExactly("GET versionId=old-version");
            assertThat(fixture.oldExists).isTrue();
            assertThat(fixture.replacementExists).isTrue();
        }
    }

    @Test
    void typedReclaimRequiresScopedProviderAndDoesNotAcknowledgeAmbiguousAbsence() throws Exception {
        try (var fixture = new Fixture()) {
            var accessor = fixture.scopedAccessor();
            var receipt = fixture.location.exactRevision("data", "old-version", fixture.data.length);
            String digest = Sha256Digests.sha256Hex(fixture.data);
            assertThatThrownBy(() -> accessor.reclaimRevision(
                    new ObjectLocation(fixture.location.profile(), "generation/other"), receipt, digest))
                    .isInstanceOf(RuntimeException.class);
            var wrongProvider = new org.pangrova.common.file.ExactObjectRevision(StorageType.OSS,
                    receipt.scopeSha256(), receipt.objectKey(), receipt.versionId(), receipt.sizeBytes());
            assertThatThrownBy(() -> accessor.reclaimRevision(fixture.location, wrongProvider, digest))
                    .isInstanceOf(RuntimeException.class);
            assertThat(fixture.calls).isEmpty();

            fixture.ignoreDelete = true;
            assertThatThrownBy(() -> accessor.reclaimRevision(fixture.location, receipt, digest))
                    .hasMessageContaining("still present");
            assertThat(fixture.oldExists).isTrue();
            fixture.ignoreDelete = false;
            fixture.missingCode = "NotFound";
            assertThatThrownBy(() -> accessor.reclaimRevision(fixture.location, receipt, digest))
                    .isInstanceOf(RuntimeException.class);
            assertThat(fixture.oldExists).isFalse();
            assertThat(fixture.replacementExists).isTrue();
            fixture.missingCode = "NoSuchKey";
            fixture.deleteMarker = true;
            assertThatThrownBy(() -> accessor.reclaimRevision(fixture.location, receipt, digest))
                    .isInstanceOf(RuntimeException.class);
            fixture.deleteMarker = false;
            accessor.reclaimRevision(fixture.location, receipt, digest);
            fixture.missingCode = "NoSuchVersion";
            accessor.reclaimRevision(fixture.location, receipt, digest);
            assertThat(fixture.calls.stream().filter(call -> call.startsWith("DELETE")).count()).isEqualTo(2);
        }
    }

    @Test
    void typedReclaimDoesNotRetryAProviderFailure() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.getFailure = true;
            var receipt = fixture.location.exactRevision("data", "old-version", fixture.data.length);
            assertThatThrownBy(() -> fixture.scopedAccessor().reclaimRevision(fixture.location, receipt,
                    Sha256Digests.sha256Hex(fixture.data))).isInstanceOf(RuntimeException.class);
            assertThat(fixture.calls).containsExactly("GET versionId=old-version");
            assertThat(fixture.oldExists).isTrue();
        }
    }

    @Test
    void independentlyConfirmsVersionAfterLostOrServerErrorDeleteResponseWithoutReplaying() throws Exception {
        for (boolean drop : List.of(false, true)) {
            try (var fixture = new Fixture()) {
                fixture.dropDeleteResponse = drop;
                fixture.deleteStatus = 503;
                var revision = fixture.location.exactRevision("data", "old-version", fixture.data.length);
                var result = fixture.scopedAccessor().reclaimRevisionWithEvidence(fixture.location, revision,
                        Sha256Digests.sha256Hex(fixture.data));
                assertThat(result.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
                assertThat(result.absenceReason()).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_VERSION);
                assertThat(fixture.calls).containsExactly("GET versionId=old-version", "DELETE versionId=old-version",
                        "GET versionId=old-version");
                assertThat(fixture.replacementExists).isTrue();
            }
        }
    }

    @Test
    void uncertainButPresentAndDefinitiveDenialRemainFailures() throws Exception {
        for (int status : List.of(503, 403)) {
            try (var fixture = new Fixture()) {
                fixture.ignoreDelete = true;
                fixture.deleteStatus = status;
                var revision = fixture.location.exactRevision("data", "old-version", fixture.data.length);
                assertThatThrownBy(() -> fixture.scopedAccessor().reclaimRevisionWithEvidence(fixture.location,
                        revision, Sha256Digests.sha256Hex(fixture.data))).hasMessageContaining("Failed to reclaim")
                        .hasCauseInstanceOf(software.amazon.awssdk.services.s3.model.S3Exception.class);
                if (status == 503) {
                    assertThat(fixture.calls).containsExactly("GET versionId=old-version",
                            "DELETE versionId=old-version", "GET versionId=old-version");
                } else {
                    assertThat(fixture.calls).containsExactly("GET versionId=old-version",
                            "DELETE versionId=old-version");
                }
                assertThat(fixture.oldExists).isTrue();
                assertThat(fixture.replacementExists).isTrue();
            }
        }
    }

    @Test
    void zeroByteRevisionStillRequiresItsChecksumAndExactAbsence() throws Exception {
        try (var fixture = new Fixture(new byte[0])) {
            var receipt = fixture.location.exactRevision("data", "old-version", 0);
            var accessor = fixture.scopedAccessor();
            assertThatThrownBy(() -> accessor.reclaimRevision(fixture.location, receipt, "0".repeat(64)))
                    .hasMessageContaining("checksum differs");
            assertThat(fixture.oldExists).isTrue();
            accessor.reclaimRevision(fixture.location, receipt, Sha256Digests.sha256Hex(fixture.data));
            assertThat(fixture.oldExists).isFalse();
            assertThat(fixture.replacementExists).isTrue();
            assertThat(fixture.calls).containsExactly("GET versionId=old-version", "GET versionId=old-version",
                    "DELETE versionId=old-version", "GET versionId=old-version");
        }
    }

    private static final class Fixture implements AutoCloseable {
        final HttpServer server;
        final S3Client client;
        final ObjectLocation location;
        final byte[] data;
        final List<String> calls = java.util.Collections.synchronizedList(new ArrayList<>());
        volatile boolean oldExists = true;
        volatile boolean replacementExists = true;
        volatile boolean ignoreDelete;
        volatile boolean getFailure;
        volatile int deleteStatus = 204;
        volatile boolean dropDeleteResponse;
        volatile boolean deleteMarker;
        volatile String missingCode = "NoSuchVersion";

        Fixture() throws Exception {
            this("immutable receipt bytes".getBytes(StandardCharsets.UTF_8));
        }

        Fixture(byte[] bytes) throws Exception {
            data = bytes.clone();
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                try (exchange) {
                    String method = exchange.getRequestMethod();
                    String query = exchange.getRequestURI().getRawQuery();
                    calls.add(method + " " + query);
                    if (!"versionId=old-version".equals(query)) {
                        if (method.equals("DELETE")) {
                            replacementExists = false;
                        }
                        exchange.sendResponseHeaders(400, -1);
                        return;
                    }
                    if (getFailure && method.equals("GET")) {
                        byte[] error = "<Error><Code>SlowDown</Code></Error>".getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(503, error.length);
                        exchange.getResponseBody().write(error);
                        return;
                    }
                    if (method.equals("DELETE")) {
                        if (!ignoreDelete && deleteStatus != 403) oldExists = false;
                        if (dropDeleteResponse) return;
                        if (deleteStatus == 204) {
                            exchange.sendResponseHeaders(204, -1);
                        } else {
                            String code = deleteStatus == 403 ? "AccessDenied" : "InternalError";
                            byte[] error = ("<Error><Code>" + code + "</Code></Error>")
                                    .getBytes(StandardCharsets.UTF_8);
                            exchange.sendResponseHeaders(deleteStatus, error.length);
                            exchange.getResponseBody().write(error);
                        }
                    } else if (!oldExists) {
                        if (deleteMarker) exchange.getResponseHeaders().set("x-amz-delete-marker", "true");
                        byte[] error = ("<Error><Code>" + missingCode + "</Code></Error>")
                                .getBytes(StandardCharsets.UTF_8);
                        if (method.equals("HEAD")) {
                            exchange.sendResponseHeaders(404, -1);
                        } else {
                            exchange.sendResponseHeaders(404, error.length);
                            exchange.getResponseBody().write(error);
                        }
                    } else {
                        exchange.getResponseHeaders().set("x-amz-version-id", "old-version");
                        exchange.getResponseHeaders().set("Content-Length", Integer.toString(data.length));
                        if (method.equals("HEAD")) {
                            exchange.sendResponseHeaders(200, -1);
                        } else {
                            exchange.sendResponseHeaders(200, data.length == 0 ? -1 : data.length);
                            exchange.getResponseBody().write(data);
                        }
                    }
                }
            });
            server.start();
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            client = S3Client.builder().endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
                    .forcePathStyle(true).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("fixture", "fixture-secret"))).build();
            location = new ObjectLocation(new StorageProfile("fixture", StorageType.S3, "bucket",
                    "generation", endpoint, "us-east-1", Map.of(), Map.of("path-style-access", "true")), "generation");
        }

        S3ObjectStoreAccessor scopedAccessor() {
            return S3ObjectStoreAccessor.forScopedClient(client, location.profile());
        }

        @Override
        public void close() {
            client.close();
            server.stop(0);
        }
    }
}
