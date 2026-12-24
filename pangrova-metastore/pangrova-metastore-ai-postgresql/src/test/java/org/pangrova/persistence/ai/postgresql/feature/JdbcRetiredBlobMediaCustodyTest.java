package org.pangrova.persistence.ai.postgresql.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Actual paged Dataset proof admission with isolated synthetic historical retirement receipts.
 * The minimum age and irreversible PostgreSQL history are not changed; no provider deletion is performed.
 */
class JdbcRetiredBlobMediaCustodyTest {
    private static final UUID PROFILE = UUID.fromString("9b4efa82-b028-4acc-872a-2f7a4ad35e8c");
    private static final String OBJECT_KEY = "warehouse/table/_pangrova/blob-segments/manifest.bin";

    @Test
    void originalPagedMediaOwnerCannotAdoptReservedSegmentManifest() throws Exception {
        verify(MigratedPostgres.create());
    }

    static void verify(DataSource db) throws Exception {
        // Same physical key and version across different registered profile names or an unknown profile.
        verifyPage(db, "segment-alias", "SEGMENT_MANIFEST", "old", "bucket", true, false);
        verifyPage(db, "segment-unknown", "SEGMENT_MANIFEST", "old", null, true, false);
        // Existing legacy roles remain fenced; unselected DATA from accepted history is not retired.
        verifyPage(db, "manifest", "MANIFEST", "old", "bucket", true, false);
        verifyPage(db, "transaction", "TRANSACTION", "old", "bucket", true, false);
        verifyPage(db, "another-version", "SEGMENT_MANIFEST", "different", "bucket", true, true);
        verifyPage(db, "another-bucket", "SEGMENT_MANIFEST", "old", "other-bucket", true, true);
        verifyPage(db, "accepted-data", "DATA", "old", "bucket", true, true);
        // An unreserved historical receipt does not itself claim deletion authority.
        verifyPage(db, "not-retired", "SEGMENT_MANIFEST", "old", "bucket", false, true);
    }

    private static void verifyPage(DataSource db, String name, String role, String retiredVersion,
            String bucket, boolean retired, boolean admitted) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), 1);
        var object = new ExactObjectRevision(StorageType.S3, "c".repeat(64), OBJECT_KEY, "old", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("sample",
                UUID.fromString("58970be2-1392-412c-86a1-3d6d3d961a24"),
                Instant.parse("2026-01-01T00:00:00Z"), "media", PROFILE, 1,
                "manifest.bin", object, "a".repeat(64), 0, 1);
        var declaration = new DatasetExternalMediaManifest.Declaration(List.of(member));
        var page = new DatasetMediaPageDeclaration.Page(0, declaration, List.of());
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 1,
                DatasetMediaPageDeclaration.leafSha256(0, 1, page.canonicalWire()));
        page.require(header);
        var source = JdbcTrainingDatasetLifecycleStoreTest.definition(key);
        var original = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) CanonicalJsonMapper.readValueUnchecked(
                original.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        document.put("read_strategy", "SNAPSHOT");
        document.set("external_media", CanonicalJsonMapper.readValueUnchecked(
                CanonicalJsonMapper.writeValueAsStringUnchecked(header), com.fasterxml.jackson.databind.JsonNode.class));
        String json = CanonicalJsonMapper.writeValueAsStringUnchecked(document);
        var logical = new TrainingDatasetVersion(original.id(), original.version(), original.ownerPrincipal(),
                original.sourceSnapshots(), original.featureVersions(), original.labelColumn(),
                original.normalizedPlan(), original.normalizedPlanSha256(), original.splitKind(), original.splitSeed(),
                original.splitSpecJson(), original.schemaJson(), original.lineageJson(), json,
                Sha256Digests.sha256Hex(json), original.createdAt());
        var definition = new Definition(key, source.source(), source.columns(), source.outputSchemaBase64(),
                source.outputSchemaSha256(), source.retentionUntil(),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(name)).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, source.sourceCatalogSha256());
        var hold = new DatasetSourceHold(definition.source(), definition.sourceCatalogSha256(),
                "batch-selection", definition.pinOwner());
        Instant now = logical.createdAt();
        store.createWithSources(logical, definition, List.of(hold), false, now);
        store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", page, now);
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("label", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", name), Set.of(), Privilege.ALTER,
                    AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        store.reservePublication(key, intent, now);
        store.confirmSourceHold(key, intent, store.sourceHolds(key).get(0).hold(), ignored -> {}, now);
        var proof = new DatasetExternalMediaManifest(logical.definitionSha256(), definition.retentionUntil(),
                List.of(member.prove(member.object(), member.objectSha256(), definition.retentionUntil())));

        // Supply a synthetic, already historical retirement receipt only inside this isolated
        // JDBC connection. The actual Dataset owner and proof admission transaction stay unchanged.
        // No persisted production retirement rows or triggers are changed.
        var historical = JdbcDatasetReadBatchLookupTest.store(withHistoricalReceipt(db,
                role, retiredVersion, bucket, retired));
        if (admitted) {
            historical.recordPagedMediaProof(key, intent, 0, proof, now);
            assertThat(store.mediaDeclarationProgress(key, "owner", now).verifiedPages()).isOne();
        } else {
            assertThatThrownBy(() -> historical.recordPagedMediaProof(key, intent, 0, proof, now))
                    .hasStackTraceContaining("Dataset media object version is held by exact cleanup");
            assertThat(store.mediaDeclarationProgress(key, "owner", now).verifiedPages()).isZero();
            assertThat(store.nextPagedMediaProof(key, intent, now)).contains(page);
        }
    }

    private static DataSource withHistoricalReceipt(DataSource original, String role, String version,
            String bucket, boolean retired) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class},
                (proxy, method, args) -> {
                    try {
                        Object result = method.invoke(original, args);
                        if (result instanceof Connection connection && "getConnection".equals(method.getName())) {
                            try {
                                seedHistoricalReceipt(connection, role, version, bucket, retired);
                            } catch (SQLException failure) {
                                connection.close();
                                throw failure;
                            }
                        }
                        return result;
                    } catch (InvocationTargetException wrapped) {
                        throw wrapped.getCause();
                    }
                });
    }

    private static void seedHistoricalReceipt(Connection c, String role, String version,
            String bucket, boolean retired) throws SQLException {
        try (var statement = c.createStatement()) {
            statement.executeUpdate("""
                    CREATE TEMP TABLE managed_source_publications(fingerprint text,dataset_uri text,
                        exact_revision_scope_sha256 text);
                    CREATE TEMP TABLE managed_lance_blob_stage_members(fingerprint text,state text,role text,
                        provider text,object_key text,version_id text);
                    CREATE TEMP TABLE managed_lance_blob_retention(fingerprint text,terminal_state text,
                        retired_at timestamptz);
                    CREATE TEMP TABLE storage_profile_revisions(incarnation_id uuid,revision bigint,
                        storage_type text,bucket text);
                    INSERT INTO managed_source_publications VALUES(repeat('e',64),'s3://bucket/warehouse/table',repeat('d',64));
                    """);
        }
        try (var statement = c.prepareStatement("""
                INSERT INTO managed_lance_blob_stage_members VALUES(repeat('e',64),'VERIFIED',?,'S3',?,?)
                """)) {
            statement.setString(1, role);
            statement.setString(2, OBJECT_KEY);
            statement.setString(3, version);
            statement.executeUpdate();
        }
        try (var statement = c.prepareStatement("""
                INSERT INTO managed_lance_blob_retention VALUES(repeat('e',64),'ACCEPTED',
                    CASE WHEN ? THEN clock_timestamp()-interval '2 days' ELSE NULL END)
                """)) {
            statement.setBoolean(1, retired);
            statement.executeUpdate();
        }
        if (bucket != null) {
            try (var statement = c.prepareStatement("INSERT INTO storage_profile_revisions VALUES(?,1,'S3',?)")) {
                statement.setObject(1, PROFILE);
                statement.setString(2, bucket);
                statement.executeUpdate();
            }
        }
    }
}
