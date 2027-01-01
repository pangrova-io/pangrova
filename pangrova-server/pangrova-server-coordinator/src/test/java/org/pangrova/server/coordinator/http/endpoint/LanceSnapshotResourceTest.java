package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.ForbiddenException;
import org.junit.jupiter.api.Test;
import org.pangrova.server.coordinator.http.endpoint.LanceSnapshotResource.SnapshotRegistrationRequest;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Request-boundary failures cannot touch Meta. The authenticated live
 * registry and HTTP contract run in LiveLanceSnapshotDeclarations.
 */
class LanceSnapshotResourceTest {
    private final LanceSnapshotResource resource = new LanceSnapshotResource(identity -> {
        throw new AssertionError("Invalid requests must never select an authority");
    });

    @Test
    void registrationRequiresAuthenticatedIdentity() {
        assertThatThrownBy(() -> resource.registerSnapshot(request("s3://bucket/dataset", "a".repeat(64)), null))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void listRequiresAuthenticatedIdentity() {
        assertThatThrownBy(() -> resource.listSnapshots("s3://bucket/dataset", null))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void registerSnapshotRejectsMissingFields() {
        assertThatThrownBy(() -> resource.registerSnapshot(null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> resource.registerSnapshot(request("", "a".repeat(64)), null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void malformedDigestIsRejectedBeforePersistence() {
        assertThatThrownBy(() -> resource.registerSnapshot(request("s3://bucket/dataset", "not-a-digest"), null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void listSnapshotsRequiresDatasetParam() {
        assertThatThrownBy(() -> resource.listSnapshots(null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("dataset query parameter is required");
    }

    private static SnapshotRegistrationRequest request(String dataset, String manifestSha256) {
        return new SnapshotRegistrationRequest(dataset, 1, "path", manifestSha256, "b".repeat(64));
    }
}
