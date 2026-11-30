package org.pangrova.metadata.file;

import org.junit.jupiter.api.Test;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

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
        assertThatThrownBy(() -> store.finish(id, StageImportJobStore.Terminal.ABORTED, second))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> store.finish(id, StageImportJobStore.Terminal.PUBLISHED, second))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(store.owned(id, second).manifest()).contains(sealed);
        assertThat(store.owned(id, second).terminal()).isEmpty();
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
        var finished = store.finish(submission.importId(), StageImportJobStore.Terminal.ABORTED, anchor);
        assertThat(finished.terminal()).contains(StageImportJobStore.Terminal.ABORTED);
        assertThat(store.runnable(10)).doesNotContain(submission.importId());
    }

    private static StageImportJobStore.Submission submission(List<String> paths) {
        var destination = new StageImportJobStore.Destination("table-id",
                new StageImportRows.Target("lake", "data", "events", "file"), "physical",
                "catalog-incarnation", 1, 0);
        return new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, destination, "b".repeat(64), paths);
    }
}
