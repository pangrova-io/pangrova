package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Actor;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.exception.CommitTimeoutException;
import org.pangrova.types.enums.PangrovaType;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergCatalogSessionScopeTest {
    private static final Actor ACTOR = new Actor("tenant-a", "alice");
    private final Query query = new Query("original", new AtomicBoolean(), new AtomicInteger());
    private final Session session = new Session(ACTOR, query);

    @Test
    void sameNamesAndQueryIdCannotReplaceAnExecutionOrDowngradeToActorOnly() {
        var replacement = new Query(query.queryId(), query.closed(), query.operations());
        assertThat(replacement).isEqualTo(query).isNotSameAs(query);
        IcebergCatalogSessionScope.run(session, () -> {
            IcebergCatalogSessionScope.run(new Session(ACTOR, query), () ->
                    assertThat(IcebergCatalogSessionScope.requireCurrent()).isEqualTo(ACTOR));
            rejectNested(new Session(ACTOR, replacement));
            rejectNested(new Session(ACTOR, null));
            rejectNested(new Session(new Actor("tenant-b", "alice"), query));
            rejectNested(new Session(new Actor("tenant-a", "bob"), query));
            assertThat(IcebergCatalogSessionScope.requireCurrent()).isEqualTo(ACTOR);
        });
        IcebergCatalogSessionScope.run(new Session(ACTOR, null), () -> rejectNested(session));
        assertOutsideScope();
        query.requireDrained();
    }

    private static void rejectNested(Session other) {
        assertThatThrownBy(() -> IcebergCatalogSessionScope.run(other, () -> {}))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void originalPermitStaysOnTheCommitThreadAndNeverLeaksToItsNextTask() throws Exception {
        var pool = Executors.newSingleThreadExecutor();
        try {
            var commits = new IcebergCommitExecutor(5_000, pool);
            IcebergCatalogSessionScope.run(session, () -> commits.execute(() -> {
                assertThat(IcebergCatalogSessionScope.requireCurrent()).isEqualTo(ACTOR);
                assertThat(query.operations().get()).isGreaterThanOrEqualTo(2);
                rejectNested(new Session(ACTOR, null));
            }, "lake.sales"));
            pool.submit(IcebergCatalogSessionScopeTest::assertOutsideScope).get(5, TimeUnit.SECONDS);
            assertOutsideScope();
            query.requireDrained();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void currentCommitMustMatchBothTheOwnerAndTheDurableActor() {
        var pool = Executors.newSingleThreadExecutor();
        try {
            var commits = new IcebergCommitExecutor(5_000, pool);
            var writes = new AtomicInteger();
            for (var changed : List.of(context("other", "tenant-a", "alice"),
                    context("original", "tenant-b", "alice"), context("original", "tenant-a", "bob"))) {
                assertThatThrownBy(() -> IcebergCatalogSessionScope.run(session, () ->
                        commits.execute(null, changed, writes::incrementAndGet, "lake.sales")))
                        .isInstanceOf(SecurityException.class);
            }
            assertThat(writes.get()).isZero();
            var original = context("original", "tenant-a", "alice");
            IcebergCatalogSessionScope.run(session, () ->
                    commits.execute(null, original, writes::incrementAndGet, "lake.sales"));
            IcebergCatalogSessionScope.run(new Session(ACTOR, null), () ->
                    commits.execute(null, original, writes::incrementAndGet, "lake.sales"));
            assertThat(writes.get()).isEqualTo(2);
            query.requireDrained();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void closedQueryCannotRetryOrOpenAnotherCatalogScope() {
        var pool = Executors.newSingleThreadExecutor();
        try {
            var commits = new IcebergCommitExecutor(5_000, pool);
            var attempts = new AtomicInteger();
            assertThatThrownBy(() -> IcebergCatalogSessionScope.run(session, () -> commits.retry(() -> {
                if (attempts.incrementAndGet() == 1) {
                    query.closed().set(true);
                    throw new CommitFailedException("original conflict");
                }
            }))).isInstanceOf(SecurityException.class);
            assertThat(attempts.get()).isOne();
            assertThatThrownBy(() -> IcebergCatalogSessionScope.run(session, () -> {}))
                    .isInstanceOf(SecurityException.class);
            assertOutsideScope();
            query.requireDrained();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void aDeferredActionCannotBorrowTheCallingThreadOrOutliveItsOriginalAdmission() {
        var calls = new AtomicInteger();
        Runnable unscoped = IcebergCatalogSessionScope.capture(calls::incrementAndGet);
        Runnable actorOnly = IcebergCatalogSessionScope.run(new Session(ACTOR, null),
                () -> IcebergCatalogSessionScope.capture(calls::incrementAndGet));
        Runnable admitted = IcebergCatalogSessionScope.run(session,
                () -> IcebergCatalogSessionScope.capture(calls::incrementAndGet));
        query.requireDrained();
        IcebergCatalogSessionScope.run(session, () -> {
            assertThatThrownBy(unscoped::run).isInstanceOf(SecurityException.class);
            assertThatThrownBy(actorOnly::run).isInstanceOf(SecurityException.class);
        });
        query.closed().set(true);
        assertThatThrownBy(admitted::run).isInstanceOf(SecurityException.class);
        assertThat(calls.get()).isZero();
        assertOutsideScope();
        query.requireDrained();
    }

    @Test
    void concurrentSessionsKeepDistinctActorsAndReleaseScopesOnFailure() throws Exception {
        var pool = Executors.newSingleThreadExecutor();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var otherActor = new Actor("tenant-b", "bob");
        var other = new Query("other", new AtomicBoolean(), new AtomicInteger());
        try {
            var work = pool.submit(() -> IcebergCatalogSessionScope.run(new Session(otherActor, other), () -> {
                entered.countDown();
                await(release);
                assertThat(IcebergCatalogSessionScope.requireCurrent()).isEqualTo(otherActor);
                throw new IllegalArgumentException("original failure");
            }));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            IcebergCatalogSessionScope.run(session, () -> {
                assertThat(IcebergCatalogSessionScope.requireCurrent()).isEqualTo(ACTOR);
                assertThat(other.operations().get()).isOne();
                release.countDown();
            });
            assertThatThrownBy(() -> work.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(IllegalArgumentException.class);
            pool.submit(IcebergCatalogSessionScopeTest::assertOutsideScope).get(5, TimeUnit.SECONDS);
            other.requireDrained();
            query.requireDrained();
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void interruptedCallerCannotReleaseTheStillExecutingCommit() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var failed = new AtomicBoolean();
        var commits = new IcebergCommitExecutor(10_000, pool);
        Thread caller = new Thread(() -> {
            try {
                IcebergCatalogSessionScope.run(session, () -> commits.execute(() -> {
                    entered.countDown();
                    await(release);
                }, "lake.sales"));
            } catch (CommitTimeoutException expected) {
                failed.set(Thread.currentThread().isInterrupted());
            }
        }, "iceberg-test-caller");
        try {
            caller.start();
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            caller.interrupt();
            caller.join(5_000);
            assertThat(caller.isAlive()).isFalse();
            assertThat(failed.get()).isTrue();
            assertThat(query.operations().get()).isOne();
            release.countDown();
            pool.submit(IcebergCatalogSessionScopeTest::assertOutsideScope).get(5, TimeUnit.SECONDS);
            query.requireDrained();
        } finally {
            release.countDown();
            pool.shutdownNow();
            caller.interrupt();
            caller.join(5_000);
        }
    }

    @Test
    void preparedCreationCannotChangeItsExecutionOrCommitAfterClosure(@TempDir Path root) throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), root.toString())) {
            catalog.createNamespace(Namespace.of("sales"));
            var metadata = new IcebergMetadata(catalog, "lake");
            var declaration = new ConnectorTableMetadata(new SchemaTableName("sales", "orders"), List.of("id"),
                    List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                    Map.of("format-version", "2"));
            var prepared = IcebergCatalogSessionScope.run(session,
                    () -> metadata.prepareCreateTable(session, declaration));
            var other = new Session(ACTOR, new Query(query.queryId(), new AtomicBoolean(), new AtomicInteger()));
            assertThatThrownBy(() -> IcebergCatalogSessionScope.run(other, prepared::commit))
                    .isInstanceOf(SecurityException.class);
            assertThat(catalog.tableExists(TableIdentifier.of("sales", "orders"))).isFalse();
            assertThat(prepared.commit()).isSameAs(prepared.output());
            assertThat(catalog.dropTable(TableIdentifier.of("sales", "orders"), true)).isTrue();
            var expired = IcebergCatalogSessionScope.run(session,
                    () -> metadata.prepareCreateTable(session, declaration));
            query.closed().set(true);
            assertThatThrownBy(expired::commit).isInstanceOf(SecurityException.class);
            assertThat(catalog.tableExists(TableIdentifier.of("sales", "orders"))).isFalse();
            query.requireDrained();
        }
    }

    private static void assertOutsideScope() {
        assertThatThrownBy(IcebergCatalogSessionScope::requireCurrent).isInstanceOf(SecurityException.class);
    }

    private static DistributedWriteCommitContext context(String id, String tenant, String principal) {
        return new DistributedWriteCommitContext(id, tenant, -1, new byte[] {1}, "a".repeat(64), principal,
                IcebergWriteReceiptFixtures.receipt(), null);
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) throw new AssertionError("Commit was never released");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }

    private record Session(Actor actor, Query query) implements ConnectorSession {
        @Override public String getUser() { return actor.principal(); }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of("sales"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", actor.tenant()); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.ofNullable(query); }
    }

    private record Query(String queryId, AtomicBoolean closed, AtomicInteger operations)
            implements ConnectorQueryAuthority {
        @Override public boolean isClosed() { return closed.get(); }
        @Override public void requireDrained() { assertThat(operations.get()).isZero(); }
        @Override public ConnectorQueryOperation enterOperation() {
            if (closed.get()) throw new IllegalStateException("Query admission closed");
            operations.incrementAndGet();
            return operations::decrementAndGet;
        }
    }
}
