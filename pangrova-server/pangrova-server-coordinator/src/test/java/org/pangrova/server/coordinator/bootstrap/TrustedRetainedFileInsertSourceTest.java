package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrustedRetainedFileInsertSourceTest {
    private static final QualifiedTableName SOURCE = new QualifiedTableName("lake", "a", "source");
    private static final QualifiedTableName TARGET = new QualifiedTableName("lake", "a", "target");
    private static final QueryOwnerEndpoint ENDPOINT = new QueryOwnerEndpoint("host", "inc", "localhost", 9090);
    private static final NativeOriginalInputLimits LIMITS = new NativeOriginalInputLimits(1, 64, 64, 1);

    @Test
    void bindsTheActualFileAndLimitsBeforeJournalPublication() {
        var row = new ExactManagedFileReference(UUID.randomUUID(), UUID.randomUUID(),
                new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "a".repeat(64), 4),
                "application/octet-stream", "c".repeat(64));
        var source = source(row, 7, "dst");
        var proof = new RequestCapture();
        var accepted = source.bind(proof, ENDPOINT, "q", "tenant", "INSERT", TARGET, LIMITS);
        assertThat(proof.request.rawSha256()).isEqualTo(accepted.requestFingerprint());
        assertThat(accepted.explicitKey()).isFalse();
        assertThat(accepted.toString()).doesNotContain(row.uri(), row.capability());
        var replacement = new ExactManagedFileReference(row.publicationId(), UUID.randomUUID(),
                row.object(), row.mimeType(), row.capability());
        for (var other : java.util.List.of(source(row, 8, "dst"), source(row, 7, "other"),
                source(replacement, 7, "dst"))) {
            var changed = other.bind(new RequestCapture(), ENDPOINT, "q", "tenant", "INSERT", TARGET, LIMITS);
            assertThat(changed.idempotencyKeyDigest()).isEqualTo(accepted.idempotencyKeyDigest());
            assertThat(changed.requestFingerprint()).isNotEqualTo(accepted.requestFingerprint());
        }
        assertThat(source.bind(new RequestCapture(), ENDPOINT, "q", "tenant", "INSERT", TARGET,
                new NativeOriginalInputLimits(1, 32, 64, 1)).requestFingerprint())
                .isNotEqualTo(accepted.requestFingerprint());
        var foreign = new RequestCapture();
        assertThatThrownBy(() -> source.bind(foreign, ENDPOINT, "q", "foreign", "INSERT", TARGET, LIMITS))
                .isInstanceOf(SecurityException.class);
        assertThat(foreign.request).isNull();
    }

    private static TrustedRetainedFileInsertSource source(ExactManagedFileReference row, long version, String column) {
        return new TrustedRetainedFileInsertSource(SOURCE, version, "b".repeat(64), "file", row, column);
    }

    private static final class RequestCapture implements ForegroundAuthenticationProof {
        private ForegroundQueryRequest request;
        @Override public UserIdentity identity() { return new UserIdentity("alice", null, null, Instant.EPOCH); }
        @Override public void bindRequest(ForegroundQueryRequest request) {
            assertThat(this.request).isNull();
            this.request = request;
        }
        @Override public void bindAdmission(ForegroundQueryAdmission admission) { throw new AssertionError(); }
        @Override public void bindSessionRequest(ForegroundSqlSessionRequest request) { throw new AssertionError(); }
    }
}
