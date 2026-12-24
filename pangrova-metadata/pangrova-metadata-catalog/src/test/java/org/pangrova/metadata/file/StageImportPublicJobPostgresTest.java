package org.pangrova.metadata.file;

import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.common.enums.StagePublicationMode;

import org.junit.jupiter.api.Test;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportPublicJobPostgresTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH);

    @Test
    void discoveryIsImmutableAcrossOwnerTakeoverAndCancellationDoesNotInventTerminalEvidence() throws Exception {
        var db = MigratedPostgres.create();
        var anchors = new JdbcExecutionAnchorStore(db);
        var store = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence());
        var submission = submission(List.of("b", "a"));
        UUID id = submission.importId();
        assertThat(store.submit(submission, USER).submission()).isEqualTo(submission);
        assertThat(store.submit(submission, USER).discovered()).isEmpty();
        assertThat(store.find(id, "tenant", "bob")).isEmpty();
        var first = anchors.tryAcquire(submission.executionId(), "owner-one", "one", Duration.ofMinutes(2))
                .orElseThrow();
        var source = new StageImportManifest.Source("a", "version-one", "etag-one", 3);
        store.discover(id, source, first);
        assertThatThrownBy(() -> store.discover(id, new StageImportManifest.Source("a", "version-two", "", 3), first))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(anchors.yield(first)).isTrue();
        var second = anchors.tryAcquire(submission.executionId(), "owner-two", "two", Duration.ofMinutes(2))
                .orElseThrow();
        assertThatThrownBy(() -> store.discover(id, source, first)).isInstanceOf(RuntimeException.class);
        assertThat(store.owned(id, second).discovered()).containsExactly(source);
        store.discover(id, new StageImportManifest.Source("b", "version-b", "", 4), second);
        var sealed = store.sealDiscovery(id, second).manifest().orElseThrow();
        assertThat(store.sealDiscovery(id, second).manifest()).contains(sealed);
        assertThatThrownBy(() -> store.allowChildSubmission(id, second)).isInstanceOf(AccessDeniedException.class);
        assertThat(store.cancel(id, "tenant", USER).cancelRequested()).isTrue();
        assertThat(store.allowChildSubmission(id, second)).isFalse();
        assertThat(store.owned(id, second).childSubmissionStarted()).isFalse();
        assertThatThrownBy(() -> store.finish(id, StageImportTerminal.ABORTED, second))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> store.finish(id, StageImportTerminal.PUBLISHED, second))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(store.owned(id, second).manifest()).contains(sealed);
        assertThat(store.owned(id, second).terminal()).isEmpty();
    }

    @Test
    void boundedDiscoveryPreservesOutOfOrderHistoryAndExactFence() throws Exception {
        boundedDiscoveryPreservesOutOfOrderHistoryAndExactFence(MigratedPostgres.create());
    }

    void boundedDiscoveryPreservesOutOfOrderHistoryAndExactFence(DataSource db) {
        var anchors = new JdbcExecutionAnchorStore(db);
        var store = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence());
        var selection = StageSourceSelection.expectedExact(List.of(
                new StageSourceSelection.Source("z.png", "v-z", 3L),
                new StageSourceSelection.Source("a.png", "v-a", 1L),
                new StageSourceSelection.Source("b.png", "v-b", 2L)));
        var submission = submission(selection.relativePaths()).withSelection(selection);
        UUID id = submission.importId();
        store.submit(submission, USER);
        var first = anchors.tryAcquire(submission.executionId(), "first", "incarnation", Duration.ofMinutes(2))
                .orElseThrow();
        var history = new StageImportManifest.Source("z.png", "v-z", "tag-z", 3);
        store.discover(id, history, first);
        var a = new StageImportManifest.Source("a.png", "v-a", "tag-a", 1);
        var b = new StageImportManifest.Source("b.png", "v-b", "tag-b", 2);
        var step = (StageImportJobStore.DiscoveryStep) store.poll(id, first);
        assertThat(step.nextPath()).contains("a.png");
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        store.checkpointDiscovery(id, a, first, checks::incrementAndGet);
        store.checkpointDiscovery(id, a, first, checks::incrementAndGet);
        assertThat(checks).hasValue(2);
        assertThatThrownBy(() -> store.checkpointDiscovery(id,
                new StageImportManifest.Source("b.png", "foreign-version", "", 2), first, () -> {}))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(anchors.yield(first)).isTrue();
        var second = anchors.tryAcquire(submission.executionId(), "second", "incarnation", Duration.ofMinutes(2))
                .orElseThrow();
        assertThatThrownBy(() -> store.checkpointDiscovery(id, b, first, () -> {}))
                .isInstanceOf(RuntimeException.class);
        assertThat(((StageImportJobStore.DiscoveryStep) store.poll(id, second)).nextPath()).contains("b.png");
        store.checkpointDiscovery(id, b, second, () -> {});
        assertThat(((StageImportJobStore.DiscoveryStep) store.poll(id, second)).nextPath()).isEmpty();
        var sealed = store.sealDiscovery(id, second).manifest().orElseThrow();
        assertThat(sealed.sources()).containsExactly(a, b, history);
        assertThat(((StageImportJobStore.Job) store.poll(id, second)).manifest()).contains(sealed);
        store.checkpointDiscovery(id, b, second, () -> {});
        store.cancel(id, "tenant", USER);
        assertThatThrownBy(() -> store.checkpointDiscovery(id, b, second, () -> {}))
                .isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void cancellationBeforeAnySealedManifestCanRetireWithoutFabricatingCopyState() throws Exception {
        var db = MigratedPostgres.create();
        var anchors = new JdbcExecutionAnchorStore(db);
        var store = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence());
        var submission = submission(List.of("a"));
        store.submit(submission, USER);
        var anchor = anchors.tryAcquire(submission.executionId(), "owner", "incarnation", Duration.ofMinutes(2))
                .orElseThrow();
        store.cancel(submission.importId(), "tenant", USER);
        var finished = store.finish(submission.importId(), StageImportTerminal.ABORTED, anchor);
        assertThat(finished.terminal()).contains(StageImportTerminal.ABORTED);
        assertThat(store.runnable(StagePublicationMode.GOVERNED_CONTENT, 10)).doesNotContain(submission.importId());
    }

    @Test
    void sourcePagesKeepCanonicalNamesAndObserveLiveDiscoveryWithoutExecutionOwnership() throws Exception {
        var db = MigratedPostgres.create();
        var anchors = new JdbcExecutionAnchorStore(db);
        var store = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence());
        // The ordinal uses the canonical Java name order, not database collation.
        var submission = submission(List.of("z.png", "b.pdf", "a.txt", "\uE000", "\uD83D\uDE00"));
        UUID id = submission.importId();
        store.submit(submission, USER);
        var first = store.sources(id, "tenant", "alice", 0, 2).orElseThrow();
        assertThat(first.sources()).extracting(StageImportJobStore.SourceObservation::relativePath)
                .containsExactly("a.txt", "b.pdf");
        assertThat(first.sources()).extracting(StageImportJobStore.SourceObservation::phase)
                .containsOnly(StoredStageSourcePhase.DISCOVERY_PENDING);
        assertThat(first.nextOffset()).isEqualTo(2);

        var owner = anchors.tryAcquire(submission.executionId(), "owner", "incarnation", Duration.ofMinutes(2))
                .orElseThrow();
        var source = new StageImportManifest.Source("z.png", "provider-version", "opaque-tag", 7);
        store.discover(id, source, owner);
        assertThat(anchors.yield(owner)).isTrue();
        // A metadata observer need not hold any parent execution grant.
        var second = store.sources(id, "tenant", "alice", 2, 2).orElseThrow();
        assertThat(second.sources()).extracting(StageImportJobStore.SourceObservation::relativePath)
                .containsExactly("z.png", "\uD83D\uDE00");
        assertThat(second.sources().get(0)).isEqualTo(new StageImportJobStore.SourceObservation(
                2, "z.png", StoredStageSourcePhase.DISCOVERED, source.sha256(), 7L, null, null, null));
        assertThat(second.job().discovered()).containsExactly(source);
        assertThat(second.nextOffset()).isEqualTo(4);
        assertThat(store.sources(id, "tenant", "alice", 4, 2).orElseThrow().sources())
                .extracting(StageImportJobStore.SourceObservation::relativePath).containsExactly("\uE000");
        assertThat(store.sources(id, "tenant", "alice", 5, 2).orElseThrow().sources()).isEmpty();
        assertThat(store.sources(id, "tenant", "bob", 0, 2)).isEmpty();
        assertThat(store.sources(id, "other", "alice", 0, 2)).isEmpty();
        assertThatThrownBy(() -> store.sources(id, "tenant", "alice", 6, 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.sources(id, "tenant", "alice", 0, 129))
                .isInstanceOf(IllegalArgumentException.class);
        var nextOwner = anchors.tryAcquire(submission.executionId(), "next", "incarnation", Duration.ofMinutes(2))
                .orElseThrow();
        store.cancel(id, "tenant", USER);
        store.finish(id, StageImportTerminal.ABORTED, nextOwner);
        var cancelled = store.sources(id, "tenant", "alice", 0, 5).orElseThrow();
        assertThat(cancelled.job().terminal()).contains(StageImportTerminal.ABORTED);
        assertThat(cancelled.sources().get(2).phase()).isEqualTo(StoredStageSourcePhase.DISCOVERED);
        assertThat(cancelled.sources().get(0).phase()).isEqualTo(StoredStageSourcePhase.DISCOVERY_PENDING);
    }

    @Test
    void maximumRequestedMembershipIsEnumeratedInBoundedPagesWithoutDiscoveryOrOwners() throws Exception {
        var db = MigratedPostgres.create();
        var store = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence());
        var paths = java.util.stream.IntStream.range(0, StageImportManifest.MAX_SOURCES)
                .mapToObj(index -> "media/" + String.format(java.util.Locale.ROOT, "%04d", index)).toList();
        var intent = submission(paths);
        store.submit(intent, USER);
        int offset = 0;
        while (offset < paths.size()) {
            var page = store.sources(intent.importId(), "tenant", "alice", offset,
                    StageImportJobStore.MAX_PAGE_SOURCES).orElseThrow();
            int next = offset + StageImportJobStore.MAX_PAGE_SOURCES;
            assertThat(page.sources()).hasSize(StageImportJobStore.MAX_PAGE_SOURCES);
            assertThat(page.sources()).extracting(StageImportJobStore.SourceObservation::relativePath)
                    .containsExactlyElementsOf(paths.subList(offset, next));
            assertThat(page.sources()).extracting(StageImportJobStore.SourceObservation::phase)
                    .containsOnly(StoredStageSourcePhase.DISCOVERY_PENDING);
            assertThat(page.nextOffset()).isEqualTo(next == paths.size() ? null : next);
            offset = next;
        }
    }

    private static StageImportJobStore.Submission submission(List<String> paths) {
        var destination = new StageImportJobStore.Destination("table-id",
                new StageImportRows.Target("lake", "data", "events", "file"), "physical",
                "catalog-incarnation", 1, 0);
        return new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, destination, "b".repeat(64), StagePublicationMode.GOVERNED_CONTENT,
                        StageSourceSelection.discoverCurrent(paths));
    }
}
