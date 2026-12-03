package org.pangrova.persistence.ai.postgresql.feature;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceReleaseClaim;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcDatasetSourceHoldsTest extends ContainerTestBase {
    private static final Instant NOW = Instant.parse("2026-09-19T00:00:00Z");
    private static final String SHA = "a".repeat(64);

    @Test
    void atomicallyReservesCompletePolicyAndRetiresOnlyAfterEverySourceIsProven() throws Exception {
        verify(MigratedPostgres.create());
    }

    static void verify(DataSource db) throws Exception {
        var first = new Source("cat.raw.a", "4", "LANCE", "uuid-a", "file:/a", "schema-a");
        var second = new Source("cat.raw.b", "7", "ICEBERG", "uuid-b", "file:/b", "schema-b");
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "multi"), 8);
        var definition = definition(key, first);
        var a = new DatasetSourceHold(first, SHA, "manifest-a", definition.pinOwner());
        var b = secondary(definition, second);
        var catalog = catalog(key, first, second);
        var store = store(db);
        store.createWithSources(catalog, definition, List.of(b, a), false, NOW);
        assertThat(store.sourceHolds(key)).extracting(row -> row.hold().source().id())
                .containsExactly(first.id(), second.id());
        var changed = new DatasetSourceHold(second, SHA, "other-manifest", b.owner());
        assertThatThrownBy(() -> store.createWithSources(catalog, definition, List.of(a, changed), true, NOW))
                .isInstanceOf(IllegalStateException.class);
        rejectScalar(db, key, "reserve");
        var target = new TablePermission(new QualifiedTableName("lake", "ml", "multi"), Set.of(), Privilege.ALTER,
                AuthorizedReadMode.NONE, PolicySnapshot.empty());
        var incomplete = new Intent("owner", new DeferredAuthorizationScope(
                List.of(select("a"), target), Optional.empty()));
        var intent = new Intent("owner", new DeferredAuthorizationScope(List.of(select("b"), select("a"), target),
                Optional.empty()));
        assertThatThrownBy(() -> store.reservePublication(key, incomplete, NOW))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.DEFINED);
        store.reservePublication(key, intent, NOW);
        assertThat(store.sourceHolds(key)).allMatch(row -> row.state() == TrainingDatasetPinState.INTENDED);
        var calls = new AtomicInteger();
        assertThat(store.confirmSourceHold(key, intent, a, ignored -> calls.incrementAndGet(), NOW).pinState())
                .isEqualTo(TrainingDatasetPinState.INTENDED);
        store.confirmSourceHold(key, intent, a, ignored -> calls.incrementAndGet(), NOW);
        assertThat(calls).hasValue(1);
        rejectScalar(db, key, "confirm");
        assertThatThrownBy(() -> store.confirmSourceHold(key, intent, changed, ignored -> calls.incrementAndGet(), NOW))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.confirmSourceHold(key, intent, b, ignored -> {
            throw new IllegalStateException("external commit acknowledgement lost");
        }, NOW)).isInstanceOf(IllegalStateException.class);
        var recovered = store(db);
        assertThat(recovered.sourceHolds(key)).extracting(row -> row.state())
                .containsExactly(TrainingDatasetPinState.PINNED, TrainingDatasetPinState.INTENDED);
        recovered.retire(key, NOW);
        assertThat(recovered.claimSourceReleases(key, NOW)).isEmpty();
        var expired = NOW.plusSeconds(61);
        var claimed = raceReleaseClaims(db, key, expired);
        assertThat(claimed).extracting(SourceReleaseClaim::hold).containsExactly(a, b);
        assertThat(claimed).extracting(SourceReleaseClaim::action)
                .containsExactly(TrainingDatasetReleaseAction.UNPIN_CONFIRMED, TrainingDatasetReleaseAction.REVOKE_UNCERTAIN);
        // No connector ACK: a restarted coordinator observes the same durable actions and identities.
        assertThat(recovered.claimSourceReleases(key, expired)).isEqualTo(claimed);
        assertThat(recovered.acknowledgeSourceRelease(claimed.get(0), expired).state()).isEqualTo(TrainingDatasetState.RETIRING);
        assertThat(recovered.claimSourceReleases(key, expired)).containsExactly(claimed.get(1));
        assertThat(recovered.acknowledgeSourceRelease(claimed.get(1), expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(recovered.claimSourceReleases(key, expired)).isEmpty();
        assertThat(recovered.acknowledgeSourceRelease(claimed.get(1), expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(recovered.sourceHolds(key)).allMatch(row -> row.state() == TrainingDatasetPinState.RELEASED);
        verifyCompleteAndUnattempted(db, key, first, second, intent);
        verifyEnrolledScalar(db);
    }

    private static void verifyEnrolledScalar(DataSource db) throws SQLException {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "single"), 17);
        var source = new Source("lake.raw.source", "42", "LANCE", "uuid", "file:/actual", "schema");
        var definition = definition(key, source);
        var hold = new DatasetSourceHold(source, SHA, "exact-v1", definition.pinOwner());
        var logical = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("id", Optional.empty()))), new TablePermission(new QualifiedTableName("lake", "ml", "single"),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        var store = store(db);
        store.createWithSources(logical, definition, List.of(hold), false, NOW);
        store.reservePublication(key, intent, NOW);
        var calls = new AtomicInteger();
        store.confirmSourceHold(key, intent, hold, ignored -> calls.incrementAndGet(), NOW);
        assertThat(calls).hasValue(1);
        try (var c = db.getConnection(); var update = c.prepareStatement(
                "UPDATE training_dataset_lifecycle SET snapshot_source_identity='wrong-manifest'"
                        + JdbcTrainingDatasetLifecycleStore.WHERE_KEY)) {
            JdbcTrainingDatasetLifecycleStore.bindKey(update, key, 1);
            assertThatThrownBy(update::executeUpdate).isInstanceOfSatisfying(SQLException.class, failure -> {
                assertThat(failure.getSQLState()).isEqualTo("P0001");
                assertThat(failure.getMessage()).contains("differs from enrolled source identity");
            });
        }
        String fingerprint = TrainingDatasetLifecycleStore.snapshotManifestSha256(
                definition, logical, intent.principal(),
                DeferredAuthorizationScopeCodec.sha256(scope),
                hold.readIdentity());
        var publication = new SnapshotPublication(fingerprint, hold.readIdentity(), NOW);
        assertThat(store.markSnapshotPublished(key, publication, intent, NOW).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(store.sourceHolds(key)).singleElement().satisfies(member ->
                assertThat(member.state()).isEqualTo(TrainingDatasetPinState.PINNED));
    }

    private static Definition definition(Key key, Source first) {
        var old = JdbcTrainingDatasetLifecycleStoreTest.definition(key);
        String digest = Sha256Digests.sha256Hex(
                ("test-dataset:" + key.version()).getBytes(StandardCharsets.UTF_8));
        return new Definition(key, first, old.columns(), old.outputSchemaBase64(), old.outputSchemaSha256(),
                old.retentionUntil(), SnapshotPinOwner.forTrainingDataset(digest).id(), TrainingDatasetReadStrategy.SNAPSHOT, SHA);
    }

    private static DatasetSourceHold secondary(Definition definition, Source source) {
        return new DatasetSourceHold(source, SHA, "manifest-b", SnapshotPinOwner.forTrainingDataset(
                DatasetSourceHold.ownerDigest(definition.pinOwner(), source.id())).id());
    }

    private static TrainingDatasetVersion catalog(Key key, Source first, Source second) {
        var original = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        String json = original.definitionJson().replace("\"lake.raw.source\":\"42\"",
                "\"cat.raw.a\":\"" + first.snapshot() + "\",\"cat.raw.b\":\"" + second.snapshot() + "\"");
        return new TrainingDatasetVersion(key.id(), key.version(), original.ownerPrincipal(),
                Map.of(first.id(), first.snapshot(), second.id(), second.snapshot()), Map.of(), original.labelColumn(),
                original.normalizedPlan(),
                original.normalizedPlanSha256(), original.splitKind(), original.splitSeed(), original.splitSpecJson(),
                original.schemaJson(), "[\"cat.raw.a\",\"cat.raw.b\"]", json,
                Sha256Digests.sha256Hex(json.getBytes(StandardCharsets.UTF_8)), NOW);
    }

    /** Old scalar coordinators cannot promote all members, publish, dispatch, or assume an impact-free cleanup. */
    private static void rejectScalar(DataSource db, Key key, String action) throws SQLException {
        String sql = switch (action) {
            case "reserve" -> "UPDATE training_dataset_lifecycle SET state='PUBLISHING',pin_state='INTENDED'";
            case "confirm" -> "UPDATE training_dataset_lifecycle SET pin_state='PINNED'";
            case "publish" -> "UPDATE training_dataset_lifecycle SET state='PUBLISHED'";
            case "export" -> "UPDATE training_dataset_lifecycle SET job_id='wrong'";
            case "release" -> "UPDATE training_dataset_lifecycle SET state='RETIRED',pin_state='RELEASED'";
            default -> throw new AssertionError("unknown trial");
        };
        try (var c = db.getConnection();
                var update = c.prepareStatement(sql + JdbcTrainingDatasetLifecycleStore.WHERE_KEY)) {
            JdbcTrainingDatasetLifecycleStore.bindKey(update, key, 1);
            assertThatThrownBy(update::executeUpdate).isInstanceOfSatisfying(SQLException.class, failure -> {
                assertThat(failure.getSQLState()).isEqualTo("P0001");
                assertThat(failure.getMessage()).contains("requires complete member proof");
            });
        }
    }

    private static void verifyCompleteAndUnattempted(DataSource db, Key firstKey, Source first, Source second,
            Intent intent) throws Exception {
        var store = store(db);
        for (int trial = 1; trial <= 2; trial++) {
            var key = new Key(firstKey.id(), firstKey.version() + trial);
            var definition = definition(key, first);
            var a = new DatasetSourceHold(first, SHA, "manifest-a", definition.pinOwner());
            var later = new Source(second.id(), Long.toString(7L + trial), second.format(), second.uuid(),
                    second.location(), second.schemaFingerprint());
            var b = secondary(definition, later);
            store.createWithSources(catalog(key, first, later), definition, List.of(b, a), false, NOW);
            if (trial == 1) {
                assertThat(store.retire(key, NOW).state()).isEqualTo(TrainingDatasetState.RETIRED);
                assertThat(store.sourceHolds(key)).allMatch(row -> row.state() == TrainingDatasetPinState.ABSENT);
                assertThat(store.claimSourceReleases(key, NOW)).isEmpty();
                continue;
            }
            store.reservePublication(key, intent, NOW);
            var calls = new AtomicInteger();
            raceDuplicateConfirmation(db, key, intent, b, calls);
            assertThat(store.confirmSourceHold(key, intent, a, ignored -> calls.incrementAndGet(), NOW).pinState())
                    .isEqualTo(TrainingDatasetPinState.PINNED);
            assertThat(calls).hasValue(2);
            rejectScalar(db, key, "publish");
            rejectScalar(db, key, "export");
            rejectScalar(db, key, "release");
            store.retire(key, NOW);
            Instant expired = NOW.plusSeconds(61);
            var claims = store.claimSourceReleases(key, expired);
            assertThat(claims).extracting(SourceReleaseClaim::hold).containsExactly(a, b);
            assertThat(claims).allMatch(claim -> claim.action() == TrainingDatasetReleaseAction.UNPIN_CONFIRMED);
            var pool = Executors.newFixedThreadPool(2);
            try {
                var firstAck = pool.submit(() -> store(db).acknowledgeSourceRelease(claims.get(0), expired));
                var secondAck = pool.submit(() -> store(db).acknowledgeSourceRelease(claims.get(1), expired));
                firstAck.get(10, TimeUnit.SECONDS);
                secondAck.get(10, TimeUnit.SECONDS);
            } finally {
                pool.shutdownNow();
            }
            assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
            assertThat(store.acknowledgeSourceRelease(claims.get(1), expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
        }
    }

    private static List<SourceReleaseClaim> raceReleaseClaims(DataSource db, Key key, Instant now)
            throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> store(db).claimSourceReleases(key, now));
            var second = pool.submit(() -> store(db).claimSourceReleases(key, now));
            var claims = first.get(10, TimeUnit.SECONDS);
            assertThat(second.get(10, TimeUnit.SECONDS)).isEqualTo(claims);
            return claims;
        } finally {
            pool.shutdownNow();
        }
    }

    private static void raceDuplicateConfirmation(DataSource db, Key key, Intent intent,
            DatasetSourceHold hold, AtomicInteger calls) throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        var ownsLock = new CountDownLatch(1);
        var replayStarted = new CountDownLatch(1);
        try {
            var first = pool.submit(() -> store(db).confirmSourceHold(key, intent, hold, ignored -> {
                calls.incrementAndGet();
                ownsLock.countDown();
                try {
                    assertThat(replayStarted.await(10, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }, NOW));
            assertThat(ownsLock.await(10, TimeUnit.SECONDS)).isTrue();
            var replay = pool.submit(() -> {
                replayStarted.countDown();
                return store(db).confirmSourceHold(key, intent, hold, ignored -> calls.incrementAndGet(), NOW);
            });
            first.get(10, TimeUnit.SECONDS);
            replay.get(10, TimeUnit.SECONDS);
            assertThat(calls).hasValue(1);
        } finally {
            pool.shutdownNow();
        }
    }

    private static TablePermission select(String name) {
        return new TablePermission(new QualifiedTableName("cat", "raw", name), Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty())));
    }

    private static JdbcTrainingDatasetLifecycleStore store(DataSource db) {
        var authority = new GenerationTransactionAuthority() {
            @Override public AuthorizedDispatch authorize(java.sql.Connection c, String tenant, String job) {
                throw new AssertionError("No generic job");
            }
            @Override public void requireCurrent(java.sql.Connection c,
                    GenerationDispatchSpec spec) {
                throw new AssertionError("No dispatch");
            }
            @Override public void requireCurrent(java.sql.Connection c, String tenant, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(tenant).isEqualTo("tenant-a");
                assertThat(principal).isEqualTo("owner");
            }
        };
        return new JdbcTrainingDatasetLifecycleStore(db, (c, job, dispatch, pages) -> {
            throw new AssertionError("No export");
        }, authority, (c, id, owner, incarnation, fence) -> { throw new AssertionError("No read execution"); });
    }
}
