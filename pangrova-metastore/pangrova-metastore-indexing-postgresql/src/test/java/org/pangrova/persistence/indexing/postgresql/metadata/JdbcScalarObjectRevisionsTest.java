package org.pangrova.persistence.indexing.postgresql.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntent;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectReceipt;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcScalarObjectRevisionsTest extends ContainerTestBase {
    private static final Instant NOW = Instant.parse("2026-12-01T00:00:00Z");
    private static final ObjectScope SCOPE = new ObjectScope("tenant", "lake", "raw", "original", 1);
    private static final String HASH = "a".repeat(64);

    @Test
    void originalObjectSurvivesRestartUntilMappedOrOrphanDeletionIsConfirmed() throws Exception {
        var source = SharedPostgresContainer.migratedDataSource("scalar_object_revisions");
        var store = open(source);
        String owner = UUID.randomUUID().toString();
        var claims = new JdbcIndexBuildClaimRepository(source);
        store.registerIndex(new IndexDescriptor("idx", "name", "lake", "raw", "events", List.of("value"),
                IndexType.HASH, Map.of(), IndexState.BUILDING, null, 0, "snapshot-0", null,
                NOW, NOW, "tenant").withSourceSchemaFingerprint("v2:" + "5".repeat(64)));
        assertThat(claims.tryClaim("idx", 0, owner, NOW)).isTrue();
        var mapped = new ScalarArtifactIntent("idx", 0, owner, "first", "oss://bucket/index/first.idx");
        var orphan = new ScalarArtifactIntent("idx", 0, owner, "second", "s3://bucket/index/second.idx");
        var first = reserveAndRecord(source, mapped, StorageType.OSS);
        var second = reserveAndRecord(source, orphan, StorageType.S3);
        assertThatThrownBy(() -> store.registerIndexFile(owner, mapping(mapped, "b".repeat(64))))
                .isInstanceOf(MetastoreException.class);
        store.registerIndexFile(owner, mapping(mapped, HASH));
        assertThat(claims.release("idx", 0, owner)).isTrue();
        assertThat(open(source).requireScalarObject(SCOPE, mapped.artifactPath(), false)).isEqualTo(first);
        deniedReclaim(store, mapped);
        deniedReclaim(store, orphan);
        assertThat(store.beginScalarArtifactReclaim(orphan)).isTrue();
        assertThat(open(source).requireScalarObject(SCOPE, orphan.artifactPath(), true)).isEqualTo(second);
        assertThat(store.beginScalarArtifactReclaim(orphan)).isTrue();
        assertThat(store.requireScalarObject(SCOPE, orphan.artifactPath(), true)).isEqualTo(second);
        store.completeScalarArtifactReclaim(orphan);
        deniedReclaim(store, orphan);

        store.dropIndex("idx", NOW.plusSeconds(1));
        var dropped = store.findIndex("idx").orElseThrow();
        assertThat(store.retireDroppedIndexMappingPage("idx", dropped.updatedAt(), 0, 2).retiredCount()).isOne();
        var pending = store.pollMappedArtifactRetirements(2).get(0);
        assertThat(store.beginMappedArtifactReclaim(pending)).isTrue();
        assertThat(open(source).requireScalarObject(SCOPE, mapped.artifactPath(), true)).isEqualTo(first);
        assertThatThrownBy(() -> store.requireScalarObject(SCOPE, mapped.artifactPath(), false))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.beginMappedArtifactReclaim(pending)).isTrue();
        assertThat(store.requireScalarObject(SCOPE, mapped.artifactPath(), true)).isEqualTo(first);
        store.completeMappedArtifactReclaim(pending);
        deniedReclaim(store, mapped);
        store.purgeIndex("idx");
    }

    private static ObjectReceipt reserveAndRecord(DataSource source, ScalarArtifactIntent intent, StorageType type)
            throws SQLException {
        String path = intent.artifactPath();
        var store = open(source);
        var target = new ExactObjectRevision.Target(type, "c".repeat(64),
                "index/" + intent.dataFilePath() + ".idx", 10);
        var receipt = new ObjectReceipt(target.acknowledged("original"), HASH);
        var other = new ObjectScope("other", "lake", "raw", "original", 1);
        var replaced = new ObjectScope("tenant", "lake", "raw", "original", 2);
        assertThatThrownBy(() -> store.claimScalarObject(SCOPE, path, target, HASH))
                .isInstanceOf(IllegalStateException.class);
        store.beginScalarArtifactWrite(intent);
        assertThatThrownBy(() -> store.claimScalarObject(other, path, target, HASH))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.claimScalarObject(SCOPE, path + "-other", target, HASH))
                .isInstanceOf(IllegalArgumentException.class);
        store.claimScalarObject(SCOPE, path, target, HASH);
        assertThatThrownBy(() -> open(source).claimScalarObject(SCOPE, path, target, HASH))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.markScalarArtifactDrained(intent)).isInstanceOf(MetastoreException.class);
        assertThatThrownBy(() -> store.recordScalarObject(replaced, path, receipt))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.recordScalarObject(SCOPE, path,
                new ObjectReceipt(receipt.object(), "f".repeat(64)))).isInstanceOf(IllegalStateException.class);
        store.recordScalarObject(SCOPE, path, receipt);
        open(source).recordScalarObject(SCOPE, path, receipt);
        assertThatThrownBy(() -> store.recordScalarObject(SCOPE, path,
                new ObjectReceipt(target.acknowledged("substitute"), HASH))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.requireScalarObject(replaced, path, false))
                .isInstanceOf(IllegalStateException.class);
        try (var connection = source.getConnection(); var mutate = connection.prepareStatement(
                "UPDATE scalar_index_object_revisions SET version_id='substitute' WHERE artifact_path=?")) {
            mutate.setString(1, path);
            assertThatThrownBy(mutate::executeUpdate).isInstanceOf(SQLException.class);
        }
        assertThat(store.requireScalarObject(SCOPE, path, false)).isEqualTo(receipt);
        store.markScalarArtifactDrained(intent);
        return receipt;
    }

    private static void deniedReclaim(JdbcIndexMetadataStore store, ScalarArtifactIntent intent) {
        assertThatThrownBy(() -> store.requireScalarObject(SCOPE, intent.artifactPath(), true))
                .isInstanceOf(IllegalStateException.class);
    }

    private static JdbcIndexMetadataStore open(DataSource source) {
        return new JdbcIndexMetadataStore(source, TableWriteAuthorityFixture.create()::requireCurrent);
    }

    private static IndexFileMapping mapping(ScalarArtifactIntent intent, String checksum) {
        return new IndexFileMapping(intent.indexId(), intent.dataFilePath(), intent.artifactPath(),
                1, 10, checksum, 0, "snapshot-0", 0, NOW, 0);
    }
}
