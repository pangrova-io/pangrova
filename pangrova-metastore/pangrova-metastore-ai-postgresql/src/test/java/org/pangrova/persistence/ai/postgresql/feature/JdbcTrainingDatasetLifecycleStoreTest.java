package org.pangrova.persistence.ai.postgresql.feature;

import org.junit.jupiter.api.Test;
import org.flywaydb.core.Flyway;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceReleaseClaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcTrainingDatasetLifecycleStoreTest extends ContainerTestBase {
    private static final Instant NOW = Instant.parse("2026-09-19T00:00:00Z");
    private static final String SHA = "a".repeat(64);

    @Test
    void externalSourceIntentAndRetentionAreIndependentFromPublicationMetadata() throws Exception {
        verifyRetention(MigratedPostgres.create());
    }

    // Also used by the Docker-free PostgreSQL 16 validation harness.
    static void verifyRetention(DataSource source) throws Exception {
        var store = store(source);
        var catalog = new JdbcFeatureCatalogStore(source);
        var id = new TrainingDatasetId("tenant-a", "lake", "ml", "training");
        var key = new Key(id, 3);
        var intent = intent(key);
        var definition = definition(key);
        var hold = hold(definition);
        var version = catalogVersion(id, key.version());
        assertThat(store.createWithSources(version, definition, List.of(hold), false, NOW).state()).isEqualTo(TrainingDatasetState.DEFINED);
        assertThat(store.createWithSources(version, definition, List.of(hold), true, NOW).definition()).isEqualTo(definition);
        assertThat(catalog.findTrainingDataset(id, key.version())).isPresent();
        assertThatThrownBy(() -> store.createWithSources(version, definition, List.of(hold), false, NOW))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.reservePublication(key, intent, NOW).pinState()).isEqualTo(TrainingDatasetPinState.INTENDED);
        assertThatThrownBy(() -> store.confirmSourceHold(key, intent, hold, ignored -> {
            throw new IllegalStateException("unknown connector result");
        }, NOW)).isInstanceOf(IllegalStateException.class);
        assertThat(store.find(key).orElseThrow().pinState()).isEqualTo(TrainingDatasetPinState.INTENDED);
        var pinCalls = new AtomicInteger();
        assertThat(store.confirmSourceHold(key, intent, hold, ignored -> pinCalls.incrementAndGet(), NOW).pinState())
                .isEqualTo(TrainingDatasetPinState.PINNED);
        store.confirmSourceHold(key, intent, hold, ignored -> pinCalls.incrementAndGet(), NOW);
        assertThat(pinCalls.get()).isEqualTo(1);
        assertThat(store.retire(key, NOW).state()).isEqualTo(TrainingDatasetState.RETIRING);
        assertThat(store.claimSourceReleases(key, NOW)).isEmpty();
        assertThatThrownBy(() -> store.reservePublication(key, intent, NOW))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.retentionCandidates(10, NOW.plusSeconds(61))).contains(key);
        var claims = store.claimSourceReleases(key, NOW.plusSeconds(61));
        assertThat(claims).hasSize(1);
        var claim = claims.get(0);
        assertThat(claim.action()).isEqualTo(TrainingDatasetReleaseAction.UNPIN_CONFIRMED);
        assertThat(store.find(key).orElseThrow().pinState()).isEqualTo(TrainingDatasetPinState.RELEASING);
        var wrong = new SourceReleaseClaim(key, claim.hold(), java.util.UUID.randomUUID(),
                claim.action(), claim.claimedAt());
        assertThatThrownBy(() -> store.acknowledgeSourceRelease(wrong, NOW.plusSeconds(61)))
                .hasMessageContaining("exact durable claim");
        var alien = new DatasetSourceHold(hold.source(), hold.catalogSha256(), hold.readIdentity(), "wrong-owner");
        var wrongOwner = new SourceReleaseClaim(key, alien, claim.claimId(), claim.action(), claim.claimedAt());
        assertThatThrownBy(() -> store.acknowledgeSourceRelease(wrongOwner, NOW.plusSeconds(61)))
                .hasMessageContaining("exact durable claim");
        assertThat(store.acknowledgeSourceRelease(claim, NOW.plusSeconds(61)).state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(store.claimSourceReleases(key, NOW.plusSeconds(61))).isEmpty();

        var secondId = new TrainingDatasetId("tenant-a", "lake", "ml", "training_pending");
        var second = new Key(secondId, 4);
        var secondDefinition = definition(second);
        store.createWithSources(catalogVersion(secondId, 4), secondDefinition, List.of(hold(secondDefinition)), false, NOW);
        store.reservePublication(second, intent(second), NOW);
        store.retire(second, NOW);
        assertThat(store.claimSourceReleases(second, NOW)).isEmpty();
        assertThat(store.find(second).orElseThrow().pinState()).isEqualTo(TrainingDatasetPinState.INTENDED);
        var afterDeadline = NOW.plusSeconds(61);
        assertThat(store.retentionCandidates(10, afterDeadline)).contains(second);
        var uncertain = store.claimSourceReleases(second, afterDeadline).get(0);
        assertThat(uncertain.action()).isEqualTo(TrainingDatasetReleaseAction.REVOKE_UNCERTAIN);
        // A failed/unknown external operation provides no ACK; recovery retains the exact uncertain action.
        var restarted = store(source);
        assertThat(restarted.claimSourceReleases(second, afterDeadline)).containsExactly(uncertain);
        assertThat(restarted.find(second).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRING);
        var wrongAction = new SourceReleaseClaim(second, uncertain.hold(), uncertain.claimId(),
                TrainingDatasetReleaseAction.UNPIN_CONFIRMED, uncertain.claimedAt());
        assertThatThrownBy(() -> restarted.acknowledgeSourceRelease(wrongAction, afterDeadline))
                .hasMessageContaining("exact durable claim");
        assertThat(restarted.acknowledgeSourceRelease(uncertain, afterDeadline).state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(store.find(second).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(store.find(new Key(new TrainingDatasetId("tenant-b", "lake", "ml", "training"), 3))).isEmpty();
        verifyFreshEnrollmentRequired(source);
    }

    @Test
    void historicalUnprovenSourceStateIsHeldWithoutReclaim() throws Exception {
        verifyUpgradeHolds(SharedPostgres.isolatedDataSource());
    }

    /** Historical rows are inserted at V207 and are never reconstructed by V208. */
    static void verifyUpgradeHolds(DataSource db) throws Exception {
        var before = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("207").load();
        before.migrate();
        before.validate();
        var store = store(db);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "unenrolled"), 5);
        var definition = definition(key);
        var logical = catalogVersion(key.id(), key.version());
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            JdbcFeatureCatalogStore.insertTrainingDataset(connection, logical);
            insertV207Definition(connection, definition);
            connection.commit();
        }
        var previous = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "old_releasing"), 6);
        var previousDefinition = definition(previous);
        var previousHold = hold(previousDefinition);
        var previousIntent = intent(previous);
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            JdbcFeatureCatalogStore.insertTrainingDataset(c, catalogVersion(previous.id(), previous.version()));
            insertV207Definition(c, previousDefinition);
            JdbcDatasetSourceHolds.insert(c, previous, List.of(previousHold));
            try (var update = c.prepareStatement("UPDATE training_dataset_lifecycle SET state='RETIRING',"
                    + "pin_state='RELEASING',publication_principal=?,authorization_scope_bytes=?"
                    + JdbcTrainingDatasetLifecycleStore.WHERE_KEY)) {
                update.setString(1, previousIntent.principal());
                update.setBytes(2, org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                        .encode(previousIntent.authorizationScope()));
                JdbcTrainingDatasetLifecycleStore.bindKey(update, previous, 3);
                assertThat(update.executeUpdate()).isOne();
            }
            try (var update = c.prepareStatement("UPDATE dataset_source_retention_members SET pin_state='RELEASING'"
                    + JdbcTrainingDatasetLifecycleStore.WHERE_KEY)) {
                JdbcTrainingDatasetLifecycleStore.bindKey(update, previous, 1);
                assertThat(update.executeUpdate()).isOne();
            }
            c.commit();
        }
        var current = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
        current.migrate();
        current.validate();
        assertThat(current.migrate().migrationsExecuted).isZero();
        assertThatThrownBy(() -> store.claimSourceReleases(previous, NOW.plusSeconds(61)))
                .hasMessageContaining("durable exact member claim");
        assertThat(store.find(previous).orElseThrow().pinState()).isEqualTo(TrainingDatasetPinState.RELEASING);
        assertThat(store.artifactReclaimCandidates(previous, 10, NOW.plusSeconds(61), java.util.Optional.empty())).isEmpty();
        assertThatThrownBy(() -> store.find(key)).hasMessageContaining("no exact enrolled primary");
        assertThatThrownBy(() -> store.sourceHolds(key)).hasMessageContaining("no exact enrolled primary");
        assertThatThrownBy(() -> store.createWithSources(logical, definition, List.of(hold(definition)), true, NOW))
                .hasMessageContaining("no exact enrolled primary");
        assertThatThrownBy(() -> store.reservePublication(key, intent(key), NOW))
                .hasMessageContaining("no exact enrolled primary");
        assertThatThrownBy(() -> store.retire(key, NOW.plusSeconds(61)))
                .hasMessageContaining("no exact enrolled primary");
        assertThat(store.retentionCandidates(10, NOW.plusSeconds(61))).doesNotContain(key);
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT state,pin_state FROM training_dataset_lifecycle" + JdbcTrainingDatasetLifecycleStore.WHERE_KEY)) {
            JdbcTrainingDatasetLifecycleStore.bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString("state")).isEqualTo("DEFINED");
                assertThat(rows.getString("pin_state")).isEqualTo("ABSENT");
            }
        }
    }

    private static void insertV207Definition(java.sql.Connection connection, Definition definition)
            throws java.sql.SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO training_dataset_lifecycle (
                    tenant_id,catalog_name,schema_name,dataset_name,version,source_id,source_snapshot,
                    source_format,source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,
                    read_strategy,columns_json,
                    output_schema_bytes,output_schema_sha256,retention_until,pin_owner,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """)) {
            int i = JdbcTrainingDatasetLifecycleStore.bindKey(statement, definition.key(), 1);
            var source = definition.source();
            statement.setString(i++, source.id());
            statement.setString(i++, source.snapshot());
            statement.setString(i++, source.format());
            statement.setString(i++, source.uuid());
            statement.setString(i++, source.location());
            statement.setString(i++, source.schemaFingerprint());
            statement.setString(i++, definition.sourceCatalogSha256());
            statement.setString(i++, definition.strategy().name());
            JdbcTrainingDatasetLifecycleStore.setColumns(statement, i++, definition.columns());
            statement.setBytes(i++, java.util.Base64.getDecoder().decode(definition.outputSchemaBase64()));
            statement.setString(i++, definition.outputSchemaSha256());
            statement.setTimestamp(i++, java.sql.Timestamp.from(definition.retentionUntil()));
            statement.setString(i++, definition.pinOwner());
            statement.setTimestamp(i, java.sql.Timestamp.from(NOW));
            assertThat(statement.executeUpdate()).isOne();
        }
    }

    private static void verifyFreshEnrollmentRequired(DataSource db) throws Exception {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "missing_new_member"), 7);
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            JdbcFeatureCatalogStore.insertTrainingDataset(c, catalogVersion(key.id(), key.version()));
            JdbcDatasetDefinitions.insertDefinition(c, definition(key), NOW);
            assertThatThrownBy(c::commit).hasMessageContaining("complete enrolled primary");
            c.rollback();
        }
        assertThat(store(db).find(key)).isEmpty();
    }

    private static Intent intent(Key key) {
        return new Intent("owner", new DeferredAuthorizationScope(List.of(
                new TablePermission(new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                        AuthorizedReadMode.SECURITY_TRANSFORMED,
                        new PolicySnapshot(Optional.empty(), Map.of("label", Optional.empty()))),
                new TablePermission(new QualifiedTableName("lake", "ml", key.id().datasetName()), Set.of(),
                        Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty()));
    }

    private static DatasetSourceHold hold(Definition definition) {
        return new DatasetSourceHold(definition.source(), definition.sourceCatalogSha256(),
                "exact-fixture-selection", definition.pinOwner());
    }

    private static JdbcTrainingDatasetLifecycleStore store(DataSource source) {
        var authority = new GenerationTransactionAuthority() {
            @Override
            public AuthorizedDispatch authorize(java.sql.Connection c, String tenant, String job) {
                throw new AssertionError("No generic job in this pin-only persistence test");
            }

            @Override
            public void requireCurrent(java.sql.Connection c,
                    org.pangrova.generation.api.job.GenerationDispatchSpec spec) {
                throw new AssertionError("No dispatch in this pin-only persistence test");
            }

            @Override
            public void requireCurrent(java.sql.Connection c, String tenant, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(tenant).isEqualTo("tenant-a");
                assertThat(principal).isEqualTo("owner");
                assertThat(scope.permissions()).hasSize(2);
            }
        };
        return new JdbcTrainingDatasetLifecycleStore(source, (c, job, dispatch, pages) -> {
            throw new AssertionError("Pin-only lifecycle must not invent an export job");
        }, authority, (c, id, owner, incarnation, fence) -> {
            throw new AssertionError("No read execution in pin-only persistence test");
        });
    }

    static Definition definition(Key key) {
        byte[] schema = {1, 2, 3};
        return new Definition(key, new Source("lake.raw.source", "42", "ICEBERG", "source-uuid",
                "file:/fixture/source", "schema-fingerprint"), List.of("label"),
                Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema),
                NOW.plusSeconds(60), "pin-" + key.version(),
                org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.MATERIALIZED, SHA);
    }

    static TrainingDatasetVersion catalogVersion(TrainingDatasetId id, long version) {
        return new TrainingDatasetVersion(id, version, "owner", Map.of("lake.raw.source", "42"),
                Map.of(), null, new byte[] {1}, SHA, FeatureSplitKind.ALL, 0,
                "{\"kind\":\"ALL\"}", "{\"label\":\"BIGINT\"}", "[\"lake.raw.source\"]",
                """
                {"source_snapshots":{"lake.raw.source":"42"},"source_query":"SELECT label FROM lake.raw.source",
                 "schema":{"label":"BIGINT"},
                 "lineage":["lake.raw.source"],"retention_until_epoch_ms":1789776060000,"read_strategy":"MATERIALIZED"}
                """, SHA, NOW);
    }
}
