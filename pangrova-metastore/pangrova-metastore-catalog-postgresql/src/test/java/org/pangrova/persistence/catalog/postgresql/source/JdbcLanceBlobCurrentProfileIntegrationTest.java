package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real original current profile lookup for both providers; no read pin, grant or Native invocation. */
class JdbcLanceBlobCurrentProfileIntegrationTest {
    @Test
    void currentOriginalS3ProfileUsesSameOwnerBeforeAndAfterConversion() throws Exception {
        verify(MigratedPostgres.create(), false);
    }

    @Test
    void currentOriginalOssProfileUsesSameOwnerBeforeAndAfterConversion() throws Exception {
        verify(MigratedPostgres.create(), true);
    }

    static void verify(DataSource ds, boolean oss) throws Exception {
        String legacy = JdbcSourceJoinedPreparationIntegrationTest.createAcceptedLegacyBlobFixture(ds, oss);
        var anchors = new JdbcExecutionAnchorStore(ds);
        String execution = "fixture-original-blob-profile";
        var owner = anchors.tryAcquire(execution, "coordinator", "reader", Duration.ofMinutes(10)).orElseThrow();
        try (var c = ds.getConnection()) {
            var current = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, legacy);
            var first = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, current,
                    "a".repeat(64), "extent-first");
            var key = first.base().key();
            var scope = new OriginalInputDefinitionScope(execution, key.tenant(), new QualifiedTableName(
                    current.deployment().catalog(), key.table().schema(), key.table().table()));
            var authority = new JdbcManagedSourceCatalog(ds, current.deployment(), ignored -> owner,
                    new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                        @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                                Set<String> names) {
                            throw new AssertionError("Current Blob profile requires no model lookups");
                        }
                        @Override public void requireCurrent(Connection connection, String principal,
                                List<ModelSnapshot> known) {
                            assertThat(known).isEmpty();
                        }
                    }, (connection, principal, declaration) -> {
                        throw new AssertionError("Metadata-only current Blob profile creates no write grant");
                    });
            var old = authority.currentOriginalBlobAppendBase(scope).orElseThrow();
            assertThat(old.profile()).isEqualTo(AcceptedSourceClosure.Profile.LEGACY);
            assertThat(authority.originalBlobAppendBase(scope, first.base()).snapshot().reference().membershipId())
                    .isEqualTo(legacy);
            c.setAutoCommit(false);
            var oldParent = JdbcLanceBlobExtentParents.originalLegacyOrigins(c, first).prior();
            c.commit();
            c.setAutoCommit(true);
            var candidate = JdbcLanceBlobExtentClosureMigrationTest.reserve(c, legacy, "a".repeat(64),
                    "extent-first", 4096 - oldParent.rows());
            c.setAutoCommit(false);
            JdbcSourceExactClosures.enrollExtent(c, current.deployment(), first);
            c.commit();
            c.setAutoCommit(true);
            JdbcLanceBlobExtentClosureMigrationTest.prepareTyped(c, candidate, first, oldParent,
                    ByteString.fromHex(Sha256Digests.sha256Hex("fixture member root")),
                    Sha256Digests.sha256Hex("fixture pack"));
            AcceptedSourceSnapshot extent = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, "a".repeat(64));
            var next = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, extent,
                    "b".repeat(64), "extent-next");
            var currentProfile = authority.currentOriginalBlobAppendBase(scope).orElseThrow();
            assertThat(currentProfile.profile()).isEqualTo(AcceptedSourceClosure.Profile.EXTENT_PACK);
            assertThat(currentProfile.snapshot().table().rows()).isEqualTo(4096);
            assertThat(authority.originalBlobAppendBase(scope, next.base()).snapshot().reference().membershipId())
                    .isEqualTo(extent.membershipId());
            assertThatThrownBy(() -> authority.originalBlobAppendBase(scope, first.base()))
                    .isInstanceOf(IllegalStateException.class);
            var wrong = new OriginalInputDefinitionScope("other-execution", scope.tenant(), scope.table());
            assertThatThrownBy(() -> authority.currentOriginalBlobAppendBase(wrong))
                    .isInstanceOf(SecurityException.class);
            try (var q = c.prepareStatement("SELECT count(*) FROM managed_source_retained_snapshot_pins WHERE fingerprint=?")) {
                q.setString(1, extent.membershipId());
                try (var row = q.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getLong(1)).isZero();
                }
            }
        } finally {
            assertThat(anchors.release(owner)).isTrue();
        }
    }
}
