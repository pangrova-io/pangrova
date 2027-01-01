package org.pangrova.testing.integration.e2e.file;

import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;

import org.eclipse.jetty.server.Server;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions;
import org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions.FrozenInputAttempt;
import org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions.Scope;
import org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions.StagedSource;
import org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions.Ticket;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Concurrent re-delivery, authority replacement and custody checks against an actual MetaServer. */
class MetaCopySourceAdmissionTest {
    private static final String NAME = "incoming";
    private static final String TENANT = "tenant-a";
    private static final String URL = "s3://bucket/data/file.parquet";
    private static final String ROOT = "s3://managed/copy-managed";
    private static final String ATTEMPT = "staging-one";
    private static final String CONTENT = "bb".repeat(32);
    private static final UserIdentity ALICE = new UserIdentity("alice", Set.of("team-a"), Map.of("region", "west"),
            Instant.parse("2026-10-16T00:00:00Z"));
    @TempDir Path directory;

    private record Fixture(MetaFileFixture meta, ExecutionAnchor anchor) {
        Scope scope(String task) {
            var revision = meta.profiles().getCurrentRevision(NAME).orElseThrow();
            return new Scope(TENANT, ALICE.principal(), NAME, revision.incarnationId(), revision.revision(),
                    URL, ROOT, "aa".repeat(32), anchor.executionId(), task, anchor.ownerId(), anchor.ownerIncarnation(),
                    meta.epoch(), anchor.fencingToken(), anchor.expiresAt().toEpochMilli());
        }

        Ticket issue(Scope requested, UserIdentity identity) {
            return meta.admissions().issue(requested, identity, anchor);
        }

        CopySourceReadAdmissions.Redemption redeem(Ticket ticket, Scope presented) {
            return meta.admissions().redeem(ticket, presented, anchor);
        }

        StagedSource record(Ticket ticket, Scope presented, StagedSource staged) {
            return meta.admissions().recordStagedSource(ticket, presented, staged, anchor);
        }
    }

    private static StorageProfile profile(String endpoint) {
        return new StorageProfile(NAME, StorageType.S3, "bucket", "data/", endpoint, "us-east-1", Map.of(), Map.of());
    }

    private static FrozenInputAttempt input(Scope scope, String task) {
        return new FrozenInputAttempt(TENANT, ALICE.principal(), scope.executionId(), scope.stagingAttemptId(),
                task, scope.controlEpoch(), scope.deadlineEpochMs());
    }

    private static StagedSource proof(String version, String root, String tenant) {
        var hash = Sha256Digests.sha256Hex(("copy\0" + tenant).getBytes(StandardCharsets.UTF_8));
        return new StagedSource(version, root + "/tenants/" + hash + "/sha256/bb/" + CONTENT, CONTENT, 123, hash);
    }

    @Test
    void issueAndRedeemFenceEveryOriginalFieldAndRevocationWinsBeforeDelivery() throws Exception {
        var server = new Server(0);
        server.start();
        try (var meta = new MetaFileFixture(directory)) {
            var f = new Fixture(meta, meta.start(EmbeddedHttpServerFactory.getPort(server)));
            assertThat(meta.profiles().createIfAbsent(profile("https://source.example"))).isTrue();
            var scope = f.scope(ATTEMPT);
            assertThatThrownBy(() -> f.issue(scope, ALICE)).isInstanceOf(AccessDeniedException.class);
            meta.change(NAME, true);
            assertThatThrownBy(() -> f.issue(scope, new UserIdentity("bob", ALICE.groups(), ALICE.attributes(),
                    ALICE.authenticatedAt()))).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> f.issue(scopeWith(scope, "tenant-b", scope.principal(),
                    scope.profileIncarnationId(), scope.profileRevision(), URL, scope.executionId(), ATTEMPT,
                    scope.ownerId(), scope.ownerIncarnation(), scope.controlEpoch(), scope.ownerFencingToken(),
                    scope.deadlineEpochMs()), ALICE)).isInstanceOf(AccessDeniedException.class);
            requireCanonicalSource(f, scope);
            var ticket = f.issue(scope, ALICE);
            assertThat(ticket.nonce()).hasSize(43);
            assertThat(ticket.toString()).doesNotContain(ticket.nonce());
            assertThat(CopySourceReadAdmissions.commandSha256(scope)).hasSize(64);
            assertThatThrownBy(() -> f.issue(scope, ALICE)).isInstanceOf(AccessDeniedException.class);
            everyScopeFieldAndUnknownNonceAreDenied(f, scope, ticket);
            var proof = proof("version-one", ROOT, TENANT);
            assertThat(f.record(ticket, scope, proof)).isEqualTo(proof);
            var derived = input(scope, "old-leaf");
            var frozen = meta.admissions().issueFrozenInput(derived, f.anchor());
            var pending = meta.prepareRedemption(scope, ticket);
            meta.change(NAME, false);
            pending.run();
            assertThatThrownBy(() -> f.redeem(ticket, scope)).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> f.redeem(frozen.ticket(), frozen.scope())).isInstanceOf(AccessDeniedException.class);
            meta.change(NAME, true);
            assertThatThrownBy(() -> f.redeem(ticket, scope)).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> meta.admissions().issueFrozenInput(derived, f.anchor()))
                    .isInstanceOf(AccessDeniedException.class);
            var next = f.scope("stage-two");
            var second = f.issue(next, ALICE);
            assertThat(f.redeem(second, next).stagedSource()).isEmpty();
            assertThat(f.record(second, next, proof)).isEqualTo(proof);
            long prior = meta.authorizationRevision();
            assertThat(meta.profiles().unregister(NAME)).isTrue();
            assertThat(meta.authorizationRevision()).isEqualTo(prior + 1);
            assertThat(meta.profiles().createIfAbsent(profile("https://other.example"))).isTrue();
            var moved = f.scope("stage-after-endpoint-move");
            assertThat(moved.profileIncarnationId()).isNotEqualTo(scope.profileIncarnationId());
            assertThatThrownBy(() -> f.issue(moved, ALICE)).isInstanceOf(AccessDeniedException.class);
            meta.change(NAME, true);
            assertThatThrownBy(() -> f.redeem(second, next)).isInstanceOf(AccessDeniedException.class);
            assertThat(f.redeem(f.issue(moved, ALICE), moved).stagedSource()).isEmpty();
            var soon = scopeWith(moved, TENANT, ALICE.principal(), moved.profileIncarnationId(), moved.profileRevision(),
                    URL, moved.executionId(), "expiring", moved.ownerId(), moved.ownerIncarnation(), moved.controlEpoch(),
                    moved.ownerFencingToken(), System.currentTimeMillis() + 2_000);
            var expired = f.issue(soon, ALICE);
            await().atMost(Duration.ofSeconds(5)).until(() -> System.currentTimeMillis() > soon.deadlineEpochMs());
            assertThatThrownBy(() -> f.redeem(expired, soon)).isInstanceOf(AccessDeniedException.class);
            var live = f.scope("live");
            var active = f.issue(live, ALICE);
            meta.closeAuthority();
            assertThatThrownBy(() -> f.issue(live, ALICE)).isInstanceOf(FileStorageException.class);
            assertThatThrownBy(() -> f.redeem(active, live)).isInstanceOf(FileStorageException.class);
        } finally {
            server.stop();
        }
    }

    @Test
    void concurrentRootsFrozenInputsAndLostReceiptsSurviveOwnerReplacement() throws Exception {
        var server = new Server(0);
        server.start();
        try (var meta = new MetaFileFixture(directory)) {
            var f = new Fixture(meta, meta.start(EmbeddedHttpServerFactory.getPort(server)));
            assertThat(meta.profiles().createIfAbsent(profile("https://source.example"))).isTrue();
            meta.change(NAME, true);
            var scope = f.scope(ATTEMPT);
            var ticket = competingIssuers(f, scope);
            var proof = proof("version-one", ROOT, TENANT);
            assertThatThrownBy(() -> f.record(ticket, scope, proof)).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> meta.admissions().issueFrozenInput(input(scope, "missing"), f.anchor()))
                    .isInstanceOf(AccessDeniedException.class);
            var reopened = meta.reopened();
            var executor = Executors.newFixedThreadPool(2);
            try {
                var results = executor.invokeAll(List.<Callable<String>>of(
                        () -> f.redeem(ticket, scope).profile().incarnationId(),
                        () -> reopened.redeem(ticket, scope, f.anchor()).profile().incarnationId()));
                for (var reply : results) assertThat(reply.get()).isEqualTo(scope.profileIncarnationId());
            } finally {
                executor.shutdownNow();
            }
            assertThat(f.record(ticket, scope, proof)).isEqualTo(proof);
            assertThat(reopened.redeem(ticket, scope, f.anchor()).stagedSource()).contains(proof);
            assertThat(reopened.recordStagedSource(ticket, scope, proof, f.anchor())).isEqualTo(proof);
            for (var conflict : List.of(proof("version-two", ROOT, TENANT),
                    proof("version-one", "s3://untrusted/root", TENANT), proof("version-one", ROOT, "other"))) {
                assertThatThrownBy(() -> f.record(ticket, scope, conflict)).isInstanceOf(AccessDeniedException.class);
            }
            assertThatThrownBy(() -> new StagedSource("version-one", proof.managedObjectUri(), CONTENT, 123,
                    "00".repeat(32))).isInstanceOf(IllegalArgumentException.class);
            var leaf = input(scope, "leaf-one");
            var original = meta.admissions().issueFrozenInput(leaf, f.anchor());
            var other = reopened.issueFrozenInput(leaf, f.anchor());
            assertThat(original.ticket()).isNotEqualTo(other.ticket());
            assertThat(original.scope()).isEqualTo(other.scope());
            assertThat(f.redeem(original.ticket(), original.scope()).stagedSource()).contains(proof);
            assertThat(f.redeem(other.ticket(), other.scope()).stagedSource()).contains(proof);
            for (var wrong : List.of(new FrozenInputAttempt("other", "alice", scope.executionId(), ATTEMPT,
                            "other", scope.controlEpoch(), scope.deadlineEpochMs()),
                    new FrozenInputAttempt(TENANT, "other", scope.executionId(), ATTEMPT, "other", scope.controlEpoch(),
                            scope.deadlineEpochMs()),
                    new FrozenInputAttempt(TENANT, "alice", scope.executionId(), ATTEMPT, leaf.taskId(),
                            scope.controlEpoch(), scope.deadlineEpochMs() + 1),
                    new FrozenInputAttempt(TENANT, "alice", scope.executionId(), ATTEMPT, leaf.taskId(),
                            scope.controlEpoch() + 1, scope.deadlineEpochMs()))) {
                assertThatThrownBy(() -> reopened.issueFrozenInput(wrong, f.anchor()))
                        .isInstanceOf(AccessDeniedException.class);
            }
            deliveries(f, scope, proof);
            meta.loseReceipts();
            assertThat(meta.takeOver()).isGreaterThan(f.anchor().fencingToken());
            assertThatThrownBy(() -> f.redeem(ticket, scope)).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> f.record(ticket, scope, proof)).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> f.issue(scope, ALICE)).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> reopened.issueFrozenInput(leaf, f.anchor())).isInstanceOf(AccessDeniedException.class);
        } finally {
            server.stop();
        }
    }

    private static Ticket competingIssuers(Fixture f, Scope scope) throws Exception {
        var start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            Callable<Optional<Ticket>> issue = () -> {
                assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                try {
                    return Optional.of(f.issue(scope, ALICE));
                } catch (AccessDeniedException rejected) {
                    return Optional.empty();
                }
            };
            var first = executor.submit(issue);
            var second = executor.submit(issue);
            start.countDown();
            var a = first.get(10, TimeUnit.SECONDS);
            var b = second.get(10, TimeUnit.SECONDS);
            assertThat(a.isPresent() ^ b.isPresent()).isTrue();
            return a.or(() -> b).orElseThrow();
        } finally {
            executor.shutdownNow();
        }
    }

    private static void deliveries(Fixture f, Scope scope, StagedSource proof) throws Exception {
        var executor = Executors.newFixedThreadPool(5);
        var armed = new CountDownLatch(1);
        var start = new CountDownLatch(1);
        try {
            var results = new java.util.ArrayList<java.util.concurrent.Future<CopySourceReadAdmissions.FrozenInput>>();
            var attempt = input(scope, "concurrent-leaf");
            for (int i = 0; i < 4; i++) {
                results.add(executor.submit(() -> {
                    armed.countDown();
                    assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
                    return f.meta().admissions().issueFrozenInput(attempt, f.anchor());
                }));
            }
            assertThat(armed.await(5, TimeUnit.SECONDS)).isTrue();
            var independent = executor.submit(() -> f.meta().admissions().issueFrozenInput(
                    input(scope, "independent"), f.anchor())).get(5, TimeUnit.SECONDS);
            assertThat(f.redeem(independent.ticket(), independent.scope()).stagedSource()).contains(proof);
            start.countDown();
            var tickets = new HashSet<Ticket>();
            for (var result : results) {
                var input = result.get(10, TimeUnit.SECONDS);
                assertThat(tickets.add(input.ticket())).isTrue();
                assertThat(f.redeem(input.ticket(), input.scope()).stagedSource()).contains(proof);
            }
            assertThat(tickets).hasSize(4);
        } finally {
            start.countDown();
            executor.shutdownNow();
        }
    }

    private static void everyScopeFieldAndUnknownNonceAreDenied(Fixture fixture, Scope scope, Ticket ticket) {
        for (var changed : new CopySourceReadAdmissions.Scope[]{
                scopeWith(scope, "tenant-b", scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), scope.executionId(),
                        scope.stagingAttemptId(), scope.ownerId(), scope.ownerIncarnation(),
                        scope.controlEpoch(), scope.ownerFencingToken(),
                        scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), "bob", scope.profileIncarnationId(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), scope.executionId(),
                        scope.stagingAttemptId(), scope.ownerId(), scope.ownerIncarnation(),
                        scope.controlEpoch(), scope.ownerFencingToken(),
                        scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), UUID.randomUUID().toString(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), scope.executionId(),
                        scope.stagingAttemptId(), scope.ownerId(), scope.ownerIncarnation(),
                        scope.controlEpoch(), scope.ownerFencingToken(),
                        scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision() + 1, scope.canonicalSourceUrl(), scope.executionId(),
                        scope.stagingAttemptId(), scope.ownerId(), scope.ownerIncarnation(),
                        scope.controlEpoch(), scope.ownerFencingToken(),
                        scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision(), "s3://bucket/data/other.parquet", scope.executionId(),
                        scope.stagingAttemptId(), scope.ownerId(), scope.ownerIncarnation(),
                        scope.controlEpoch(), scope.ownerFencingToken(),
                        scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), "other-execution",
                        scope.stagingAttemptId(), scope.ownerId(), scope.ownerIncarnation(),
                        scope.controlEpoch(), scope.ownerFencingToken(),
                        scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), scope.executionId(), "other-attempt",
                        scope.ownerId(), scope.ownerIncarnation(), scope.controlEpoch(), scope.ownerFencingToken(),
                        scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), scope.executionId(),
                        scope.stagingAttemptId(), "other-owner", scope.ownerIncarnation(),
                        scope.controlEpoch(), scope.ownerFencingToken(), scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), scope.executionId(),
                        scope.stagingAttemptId(), scope.ownerId(), "other-incarnation",
                        scope.controlEpoch(), scope.ownerFencingToken(), scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), scope.executionId(),
                        scope.stagingAttemptId(), scope.ownerId(), scope.ownerIncarnation(),
                        scope.controlEpoch() + 1, scope.ownerFencingToken(),
                        scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), scope.executionId(),
                        scope.stagingAttemptId(), scope.ownerId(), scope.ownerIncarnation(),
                        scope.controlEpoch(), scope.ownerFencingToken() + 1,
                        scope.deadlineEpochMs()),
                scopeWith(scope, scope.tenantId(), scope.principal(), scope.profileIncarnationId(),
                        scope.profileRevision(), scope.canonicalSourceUrl(), scope.executionId(),
                        scope.stagingAttemptId(), scope.ownerId(), scope.ownerIncarnation(),
                        scope.controlEpoch(), scope.ownerFencingToken(),
                        scope.deadlineEpochMs() + 1)}) {
            assertThatThrownBy(() -> fixture.redeem(ticket, changed))
                    .isInstanceOf(AccessDeniedException.class);
        }
        var redirectedRoot = new CopySourceReadAdmissions.Scope(scope.tenantId(),
                scope.principal(), scope.profileName(), scope.profileIncarnationId(),
                scope.profileRevision(), scope.canonicalSourceUrl(), "s3://untrusted/copy-managed",
                scope.managedBackendIdentitySha256(),
                scope.executionId(), scope.stagingAttemptId(), scope.ownerId(),
                scope.ownerIncarnation(), scope.controlEpoch(), scope.ownerFencingToken(),
                scope.deadlineEpochMs());
        assertThatThrownBy(() -> fixture.redeem(ticket, redirectedRoot))
                .isInstanceOf(AccessDeniedException.class);
        var redirectedBackend = new CopySourceReadAdmissions.Scope(scope.tenantId(),
                scope.principal(), scope.profileName(), scope.profileIncarnationId(),
                scope.profileRevision(), scope.canonicalSourceUrl(), scope.managedStorageRootUri(),
                "b".repeat(64), scope.executionId(), scope.stagingAttemptId(), scope.ownerId(),
                scope.ownerIncarnation(), scope.controlEpoch(), scope.ownerFencingToken(),
                scope.deadlineEpochMs());
        assertThatThrownBy(() -> fixture.redeem(ticket, redirectedBackend))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> fixture.redeem(
                new CopySourceReadAdmissions.Ticket("A".repeat(43)), scope))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(fixture.redeem(ticket, scope).profile().profile().bucket()).isEqualTo("bucket");
    }

    private static void requireCanonicalSource(Fixture fixture, Scope scope) {
        for (String url : new String[]{"S3://bucket/data/file.parquet",
                "s3://bucket/data/../file.parquet", "s3://bucket/data/%2e%2e/file.parquet",
                "s3://other/data/file.parquet", "s3://bucket/other/file.parquet",
                "s3://bucket/data/file.parquet?versionId=latest"}) {
            var changed = scopeWith(scope, scope.tenantId(), scope.principal(),
                    scope.profileIncarnationId(), scope.profileRevision(), url,
                    scope.executionId(), scope.stagingAttemptId(), scope.ownerId(),
                    scope.ownerIncarnation(), scope.controlEpoch(), scope.ownerFencingToken(),
                    scope.deadlineEpochMs());
            assertThatThrownBy(() -> fixture.issue(changed, ALICE))
                    .isInstanceOf(AccessDeniedException.class);
        }
    }

    private static CopySourceReadAdmissions.Scope scopeWith(
            CopySourceReadAdmissions.Scope base, String tenant, String principal,
            String incarnation, long revision, String url, String execution, String attempt,
            String owner, String ownerIncarnation, long epoch, long fence, long deadline) {
        return new CopySourceReadAdmissions.Scope(tenant, principal, base.profileName(),
                incarnation, revision, url, base.managedStorageRootUri(),
                base.managedBackendIdentitySha256(),
                execution, attempt, owner, ownerIncarnation,
                epoch, fence, deadline);
    }
}
