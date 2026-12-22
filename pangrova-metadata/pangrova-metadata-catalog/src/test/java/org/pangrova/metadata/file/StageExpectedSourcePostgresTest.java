package org.pangrova.metadata.file;

import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.common.enums.StagePublicationMode;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.enums.StageDiscoveryFailureCode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Official versioned OSS protocol + PostgreSQL oracle, not activation of the public S3 Stage gate on OSS. */
class StageExpectedSourcePostgresTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH);

    @TempDir
    Path directory;

    @Test
    void originalExpectedVersionRejectsChangedCurrentWithoutStartingPhysicalImport() throws Exception {
        var db = MigratedPostgres.create();
        var fence = new JdbcExecutionTransactionFence();
        var store = new JdbcStageImportJobStore(db, fence);
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var http = new StageExactOssFixture(directory); var provider = http.provider()) {
            var incoming = http.location("incoming");
            var accessor = provider.accessor(incoming.profile());
            byte[] initial = {1, 2, 3};
            var first = accessor.putReservedRevision(incoming, "b.png", new ByteArrayInputStream(initial),
                    initial.length, null);
            accessor.putReservedRevision(incoming, "a.png", new ByteArrayInputStream(initial), initial.length, null);
            var a = accessor.head(incoming, "a.png");
            var b = accessor.head(incoming, "b.png");
            var selection = StageSourceSelection.expectedExact(List.of(expected(b), expected(a)));
            var submission = submission(selection);
            UUID id = submission.importId();
            store.submit(submission, USER);
            var owner = anchors.tryAcquire(submission.executionId(), "owner", "one", Duration.ofMinutes(2))
                    .orElseThrow();
            store.discover(id, observed(a), owner);

            // A normal authorized producer publishes another version after this job's explicit selection.
            byte[] replacement = {4, 5, 6};
            accessor.putReservedRevision(incoming, "b.png", new ByteArrayInputStream(replacement),
                    replacement.length, null);
            var changed = accessor.head(incoming, "b.png");
            assertThat(changed.immutableVersionId()).isNotEqualTo(b.immutableVersionId());
            assertThat(changed.size()).isEqualTo(b.size());
            int requests = http.requestCount();
            var rejected = store.rejectDiscovery(id, changed, owner);
            assertThat(rejected.terminal()).contains(StageImportTerminal.ABORTED);
            assertThat(rejected.failureCode()).isEqualTo("STAGE_SOURCE_VERSION_CHANGED");
            assertThat(rejected.cancelRequested()).isFalse();
            assertThat(rejected.discovered()).containsExactly(observed(a));
            assertThat(rejected.manifest()).isEmpty();
            assertThat(rejected.childSubmissionStarted()).isFalse();
            assertThat(store.rejectDiscovery(id, changed, owner)).isEqualTo(rejected);
            assertThat(store.runnable(StagePublicationMode.GOVERNED_CONTENT, 10)).doesNotContain(id);
            assertThat(anchors.yield(owner)).isTrue();
            var recovered = new JdbcStageImportJobStore(db, fence);
            assertThat(recovered.submit(submission, USER)).isEqualTo(rejected);
            assertThat(recovered.cancel(id, "tenant", USER)).isEqualTo(rejected);
            var page = recovered.sources(id, "tenant", "alice", 0, 2).orElseThrow();
            assertThat(page.sources()).extracting(StageImportJobStore.SourceObservation::phase).containsExactly(
                    StoredStageSourcePhase.DISCOVERED, StoredStageSourcePhase.DISCOVERY_PENDING);
            assertThat(page.sources().get(0).discoveryFailureCode()).isNull();
            assertThat(page.sources().get(1).discoveryFailureCode())
                    .isEqualTo(StageDiscoveryFailureCode.STAGE_SOURCE_VERSION_CHANGED);
            assertThat(page.sources().get(1).sourceSha256()).isNull();
            assertThat(page.sources().get(1).sizeBytes()).isNull();
            assertThat(http.requestCount()).isEqualTo(requests);
            assertThat(count(db, "stage_import_discovery_rejections")).isEqualTo(1);
            assertThat(count(db, "stage_import_manifests")).isZero();
            assertThat(count(db, "stage_import_copy_admissions")).isZero();
            assertThat(count(db, "stage_import_write_bindings")).isZero();
            // The original selected revision is still solely an independent retained test object.
            try (var input = accessor.openRevisionRange(incoming, first, 0, initial.length)) {
                assertThat(input.readAllBytes()).containsExactly(initial);
            }
        }
    }

    @Test
    void matchingExactDiscoverySealsOriginalMembershipAndSizeMismatchHasOwnFailure() throws Exception {
        var db = MigratedPostgres.create();
        var store = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence());
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var http = new StageExactOssFixture(directory); var provider = http.provider()) {
            var incoming = http.location("incoming");
            var accessor = provider.accessor(incoming.profile());
            accessor.putReservedRevision(incoming, "a.png", new ByteArrayInputStream(new byte[]{1}), 1, null);
            var head = accessor.head(incoming, "a.png");
            var good = submission(StageSourceSelection.expectedExact(List.of(expected(head))));
            UUID id = good.importId();
            store.submit(good, USER);
            var owner = anchors.tryAcquire(good.executionId(), "owner", "one", Duration.ofMinutes(2))
                    .orElseThrow();
            store.discover(id, observed(head), owner);
            var sealed = store.sealDiscovery(id, owner);
            assertThat(sealed.manifest().orElseThrow().sources()).containsExactly(observed(head));
            assertThat(store.sealDiscovery(id, owner)).isEqualTo(sealed);
            assertThatThrownBy(() -> store.submit(new StageImportJobStore.Submission(good.importId(),
                    good.tenantId(), good.principal(), good.stageId(), good.stageRevision(), good.profileName(),
                    good.profileIncarnation(), good.profileRevision(), good.destination(), good.backendSha256(), good.publicationMode(),
                    StageSourceSelection.discoverCurrent(List.of(head.path()))), USER))
                    .isInstanceOf(AccessDeniedException.class);
            var wrongSize = submission(StageSourceSelection.expectedExact(List.of(
                    new StageSourceSelection.Source(head.path(), head.immutableVersionId(), head.size() + 1))));
            store.submit(wrongSize, USER);
            var second = anchors.tryAcquire(wrongSize.executionId(), "owner", "two", Duration.ofMinutes(2))
                    .orElseThrow();
            var rejected = store.rejectDiscovery(wrongSize.importId(), head, second);
            assertThat(rejected.failureCode()).isEqualTo("STAGE_SOURCE_SIZE_MISMATCH");
            assertThat(rejected.manifest()).isEmpty();
            assertThat(store.sources(wrongSize.importId(), "tenant", "alice", 0, 1).orElseThrow()
                    .sources().get(0).discoveryFailureCode())
                    .isEqualTo(StageDiscoveryFailureCode.STAGE_SOURCE_SIZE_MISMATCH);
            var cancelled = submission(StageSourceSelection.expectedExact(List.of(expected(head))));
            store.submit(cancelled, USER);
            var third = anchors.tryAcquire(cancelled.executionId(), "owner", "three", Duration.ofMinutes(2))
                    .orElseThrow();
            store.cancel(cancelled.importId(), "tenant", USER);
            var terminal = store.finish(cancelled.importId(), StageImportTerminal.ABORTED, third);
            assertThat(terminal.cancelRequested()).isTrue();
            assertThat(terminal.failureCode()).isNull();
            assertThat(store.sources(cancelled.importId(), "tenant", "alice", 0, 1).orElseThrow()
                    .sources().get(0).discoveryFailureCode()).isNull();
            assertThat(count(db, "stage_import_discovery_rejections")).isEqualTo(1);
            try (var connection = db.getConnection(); var query = connection.prepareStatement(
                    "SELECT submission_json::text FROM stage_import_jobs WHERE import_id=?")) {
                query.setObject(1, id);
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    var mapper = JsonMapperFactory.create();
                    var json = mapper.readTree(rows.getString(1));
                    assertThat(json.has("relativePaths")).isFalse();
                    assertThat(json.has("expectedSources")).isFalse();
                    assertThat(mapper.treeToValue(json.get("selection"), StageSourceSelection.class))
                            .isEqualTo(good.selection());
                }
            }
        }
    }

    @Test
    void fullBoundedMembershipReportsOnlyTheObservedRejectedSourceAcrossLivePages() throws Exception {
        var db = MigratedPostgres.create();
        var store = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence());
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var http = new StageExactOssFixture(directory); var provider = http.provider()) {
            var incoming = http.location("incoming");
            var accessor = provider.accessor(incoming.profile());
            String rejectedPath = "media/0257";
            accessor.putReservedRevision(incoming, rejectedPath, new ByteArrayInputStream(new byte[]{1}), 1, null);
            var original = accessor.head(incoming, rejectedPath);
            var selected = java.util.stream.IntStream.range(0, StageSourceSelection.MAX_SOURCES)
                    .mapToObj(index -> "media/" + String.format(java.util.Locale.ROOT, "%04d", index))
                    .map(path -> path.equals(rejectedPath) ? expected(original)
                            : new StageSourceSelection.Source(path, "requested-only-version", 1L)).toList();
            var submission = submission(StageSourceSelection.expectedExact(selected));
            UUID id = submission.importId();
            store.submit(submission, USER);
            var before = store.sources(id, "tenant", "alice", 0, 128).orElseThrow();
            assertThat(before.job().terminal()).isEmpty();
            assertThat(before.sources()).extracting(StageImportJobStore.SourceObservation::discoveryFailureCode)
                    .containsOnlyNulls();
            // Only one ordinary positively observed new version is used; the other requested
            // source expectations remain unattempted and are never reported as failures.
            accessor.putReservedRevision(incoming, rejectedPath, new ByteArrayInputStream(new byte[]{2}), 1, null);
            var changed = accessor.head(incoming, rejectedPath);
            var owner = anchors.tryAcquire(submission.executionId(), "owner", "one", Duration.ofMinutes(2))
                    .orElseThrow();
            store.rejectDiscovery(id, changed, owner);
            int requests = http.requestCount();
            int rejectionCount = 0;
            for (int offset = 0; offset < selected.size(); offset += StageImportJobStore.MAX_PAGE_SOURCES) {
                var page = store.sources(id, "tenant", "alice", offset, StageImportJobStore.MAX_PAGE_SOURCES)
                        .orElseThrow();
                assertThat(page.job().failureCode()).isEqualTo("STAGE_SOURCE_VERSION_CHANGED");
                assertThat(page.sources()).hasSize(StageImportJobStore.MAX_PAGE_SOURCES);
                for (var source : page.sources()) {
                    assertThat(source.phase()).isEqualTo(StoredStageSourcePhase.DISCOVERY_PENDING);
                    assertThat(source.sourceSha256()).isNull();
                    assertThat(source.sizeBytes()).isNull();
                    if (source.relativePath().equals(rejectedPath)) {
                        assertThat(source.discoveryFailureCode())
                                .isEqualTo(StageDiscoveryFailureCode.STAGE_SOURCE_VERSION_CHANGED);
                        rejectionCount++;
                    } else {
                        assertThat(source.discoveryFailureCode()).isNull();
                    }
                }
            }
            assertThat(rejectionCount).isOne();
            assertThat(store.sources(id, "tenant", "bob", 256, 128)).isEmpty();
            assertThat(http.requestCount()).isEqualTo(requests);
            assertThat(count(db, "stage_import_manifests")).isZero();
        }
    }

    @Test
    void originalRejectionRowSurvivesTheAdditiveMigrationAndExactReplay() throws Exception {
        var db = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("235").load().migrate();
        var fence = new JdbcExecutionTransactionFence();
        var jobs = new JdbcStageImportJobStore(db, fence);
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var http = new StageExactOssFixture(directory); var provider = http.provider()) {
            var incoming = http.location("incoming");
            var accessor = provider.accessor(incoming.profile());
            accessor.putReservedRevision(incoming, "a.png", new ByteArrayInputStream(new byte[]{1}), 1, null);
            var expected = expected(accessor.head(incoming, "a.png"));
            accessor.putReservedRevision(incoming, "a.png", new ByteArrayInputStream(new byte[]{2}), 1, null);
            var changed = accessor.head(incoming, "a.png");
            var submission = submission(StageSourceSelection.expectedExact(List.of(expected)));
            var id = submission.importId();
            jobs.submit(submission, USER);
            var owner = anchors.tryAcquire(submission.executionId(), "owner", "old-cohort",
                    Duration.ofMinutes(2)).orElseThrow();
            // The actual V207 schema generates the original version-mismatch code; seed only its
            // original typed evidence under a real fence before the new migration is installed.
            try (var connection = db.getConnection()) {
                connection.setAutoCommit(false);
                fence.requireCurrent(connection, owner.executionId(), owner.ownerId(), owner.ownerIncarnation(),
                        owner.fencingToken());
                try (var insert = connection.prepareStatement("""
                        INSERT INTO stage_import_discovery_rejections(import_id,relative_path,expected_version,
                            expected_size_bytes,observed_version,observed_size_bytes,observed_etag,observed_source_sha256)
                        VALUES(?,?,?,?,?,?,?,?)
                        """)) {
                    var observed = observed(changed);
                    insert.setObject(1, id);
                    insert.setString(2, expected.relativePath());
                    insert.setString(3, expected.immutableVersionId());
                    insert.setLong(4, expected.sizeBytes());
                    insert.setString(5, observed.immutableVersion());
                    insert.setLong(6, observed.sizeBytes());
                    insert.setString(7, observed.etag());
                    insert.setString(8, observed.sha256());
                    assertThat(insert.executeUpdate()).isOne();
                }
                connection.commit();
            }
            String original = rejectionRow(db, id);
            var upgrade = Flyway.configure().dataSource(db).locations("classpath:db/migration")
                    .target("236").load();
            assertThat(upgrade.migrate().migrationsExecuted).isOne();
            assertThat(upgrade.migrate().migrationsExecuted).isZero();
            var latest = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
            latest.migrate();
            latest.validate();
            assertThat(latest.migrate().migrationsExecuted).isZero();
            assertThat(rejectionRow(db, id)).isEqualTo(original);
            var rejected = jobs.find(id, "tenant", USER.principal()).orElseThrow();
            assertThat(rejected.failureCode()).isEqualTo("STAGE_SOURCE_VERSION_CHANGED");
            assertThat(jobs.rejectDiscovery(id, changed, owner)).isEqualTo(rejected);
            assertThat(anchors.yield(owner)).isTrue();
            assertThat(jobs.submit(submission, USER)).isEqualTo(rejected);
            assertThat(count(db, "stage_import_discovery_rejections")).isOne();
            assertThat(count(db, "stage_import_manifests")).isZero();
        }
    }

    private static String rejectionRow(DataSource db, UUID id) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT row_to_json(r)::text FROM stage_import_discovery_rejections r WHERE import_id=?
                """)) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getString(1);
            }
        }
    }

    private static StageSourceSelection.Source expected(FileStat stat) {
        return new StageSourceSelection.Source(stat.path(), stat.immutableVersionId(), stat.size());
    }

    private static StageImportManifest.Source observed(FileStat stat) {
        return new StageImportManifest.Source(stat.path(), stat.immutableVersionId(), stat.etag(), stat.size());
    }

    private static StageImportJobStore.Submission submission(StageSourceSelection selection) {
        var destination = new StageImportJobStore.Destination("table-id",
                new StageImportRows.Target("lake", "data", "events", "file"), "physical",
                "catalog-incarnation", 1, 0);
        return new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, destination, "b".repeat(64), StagePublicationMode.GOVERNED_CONTENT, selection);
    }

    private static long count(DataSource db, String table) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT count(*) FROM " + table)) {
            if (!rows.next()) throw new AssertionError("missing count");
            return rows.getLong(1);
        }
    }
}
