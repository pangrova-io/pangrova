package org.pangrova.persistence.ai.postgresql.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.PinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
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
    static void verifyRetention(DataSource source) {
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
        var store = new JdbcTrainingDatasetLifecycleStore(source, (c, job, dispatch, pages) -> {
            throw new AssertionError("Pin-only lifecycle must not invent an export job");
        }, authority, (c, id, owner, incarnation, fence) -> {
            throw new AssertionError("No read execution in pin-only persistence test");
        });
        var catalog = new JdbcFeatureCatalogStore(source);
        var id = new TrainingDatasetId("tenant-a", "lake", "ml", "training");
        var key = new Key(id, 3);
        var intent = new Intent("owner", DeferredAuthorizationScope.raw(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"),
                new QualifiedTableName("lake", "ml", "training")));
        var definition = definition(key);
        var version = catalogVersion(id, key.version());
        assertThat(store.create(version, definition, false, NOW).state()).isEqualTo(State.DEFINED);
        assertThat(store.create(version, definition, true, NOW).definition()).isEqualTo(definition);
        assertThat(catalog.findTrainingDataset(id, key.version())).isPresent();
        assertThatThrownBy(() -> store.create(version, definition, false, NOW))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.reservePublication(key, intent, NOW).pinState()).isEqualTo(PinState.INTENDED);
        assertThatThrownBy(() -> store.markPinned(key, intent, ignored -> {
            throw new IllegalStateException("unknown connector result");
        }, NOW)).isInstanceOf(IllegalStateException.class);
        assertThat(store.find(key).orElseThrow().pinState()).isEqualTo(PinState.INTENDED);
        var pinCalls = new AtomicInteger();
        assertThat(store.markPinned(key, intent, ignored -> pinCalls.incrementAndGet(), NOW).pinState())
                .isEqualTo(PinState.PINNED);
        store.markPinned(key, intent, ignored -> pinCalls.incrementAndGet(), NOW);
        assertThat(pinCalls.get()).isEqualTo(1);
        assertThat(store.retire(key, NOW).state()).isEqualTo(State.RETIRING);
        assertThat(store.claimSourceRelease(key, NOW)).isEmpty();
        assertThatThrownBy(() -> store.reservePublication(key, intent, NOW))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.retentionCandidates(10, NOW.plusSeconds(61))).contains(key);
        assertThat(store.claimSourceRelease(key, NOW.plusSeconds(61)).orElseThrow().pinState())
                .isEqualTo(PinState.RELEASING);
        assertThatThrownBy(() -> store.markSourceReleased(key, "wrong-owner", NOW.plusSeconds(61)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.markSourceReleased(key, definition.pinOwner(), NOW.plusSeconds(61)).state())
                .isEqualTo(State.RETIRED);
        assertThat(store.claimSourceRelease(key, NOW.plusSeconds(61))).isEmpty();

        var secondId = new TrainingDatasetId("tenant-a", "lake", "ml", "training_pending");
        var second = new Key(secondId, 4);
        store.create(catalogVersion(secondId, 4), definition(second), false, NOW);
        store.reservePublication(second, intent, NOW);
        store.retire(second, NOW);
        assertThat(store.claimSourceRelease(second, NOW.plusSeconds(61))).isEmpty();
        assertThat(store.find(second).orElseThrow().pinState()).isEqualTo(PinState.INTENDED);
        var afterDeadline = NOW.plusSeconds(61);
        assertThat(store.retentionCandidates(10, afterDeadline)).contains(second);
        assertThat(store.revokeUnconfirmedSource(second, NOW, ignored -> {
            throw new AssertionError("No revocation before the retention deadline");
        })).isFalse();
        assertThat(store.revokeUnconfirmedSource(second, afterDeadline, ignored -> false)).isFalse();
        assertThatThrownBy(() -> store.revokeUnconfirmedSource(second, afterDeadline, ignored -> {
            throw new IllegalStateException("unknown connector commit");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(store.find(second).orElseThrow().pinState()).isEqualTo(PinState.INTENDED);
        assertThat(store.revokeUnconfirmedSource(second, afterDeadline, claim -> {
            assertThat(claim.definition().key()).isEqualTo(second);
            assertThat(claim.definition().pinOwner()).isEqualTo(definition(second).pinOwner());
            return true;
        })).isTrue();
        assertThat(store.find(second).orElseThrow().state()).isEqualTo(State.RETIRED);
        assertThat(store.find(new Key(new TrainingDatasetId("tenant-b", "lake", "ml", "training"), 3))).isEmpty();
    }

    private static Definition definition(Key key) {
        byte[] schema = {1, 2, 3};
        return new Definition(key, new Source("lake.raw.source", "42", "ICEBERG", "source-uuid",
                "file:/fixture/source", "schema-fingerprint"), List.of("label"),
                Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema),
                NOW.plusSeconds(60), "pin-" + key.version());
    }

    private static TrainingDatasetVersion catalogVersion(TrainingDatasetId id, long version) {
        return new TrainingDatasetVersion(id, version, "owner", Map.of("lake.raw.source", "42"),
                Map.of(), "label", new byte[] {1}, SHA, FeatureSplitKind.ALL, 0,
                "{\"kind\":\"ALL\"}", "{\"label\":\"BIGINT\"}", "[\"lake.raw.source\"]",
                """
                {"source_snapshots":{"lake.raw.source":"42"},"source_query":"SELECT label FROM lake.raw.source",
                 "feature_versions":{},"label":"label","split":{"kind":"ALL"},"schema":{"label":"BIGINT"},
                 "lineage":["lake.raw.source"],"retention_until_epoch_ms":1789776060000}
                """, SHA, NOW);
    }
}
