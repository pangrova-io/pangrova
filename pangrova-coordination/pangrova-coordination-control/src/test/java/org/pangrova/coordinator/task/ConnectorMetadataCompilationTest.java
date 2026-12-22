package org.pangrova.coordinator.task;

import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorMetadataLease;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConnectorMetadataCompilationTest {
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "original-user"; }
        @Override public Optional<String> getCatalog() { return Optional.of("catalog"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() {
            return Map.of("queryId", "original-query", "tenantId", "tenant", "read-option", "exact");
        }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    };

    @Test
    void successfulCompilationReturnsOnlyAfterItsActualOwnerIsDrained() {
        var metadata = new RecordingMetadata();
        var observed = new AtomicReference<ConnectorMetadataScope>();
        try (var compiler = new ConnectorMetadataCompilation(1)) {
            String result = compiler.execute(SESSION, session -> {
                var authority = ConnectorMetadataScope.require(session.getQueryAuthority().orElseThrow());
                assertThat(session.getUser()).isEqualTo(SESSION.getUser());
                assertThat(session.getCatalog()).isEqualTo(SESSION.getCatalog());
                assertThat(session.getSchema()).isEqualTo(SESSION.getSchema());
                assertThat(session.getProperties()).containsEntry("tenantId", "tenant")
                        .containsEntry("read-option", "exact").containsEntry("queryId", authority.queryId());
                assertThat(authority.queryId()).isNotEqualTo(SESSION.getProperties().get("queryId"));
                observed.set(authority);
                assertThat(authority.acquireMetadata("catalog", metadata::lease).metadata()).isSameAs(metadata);
                assertThat(authority.acquireMetadata("catalog", () -> {
                    throw new AssertionError("The actual retained owner must already be present");
                }).metadata()).isSameAs(metadata);
                assertThat(metadata.cleaned).isEmpty();
                return "detached";
            });
            assertThat(result).isEqualTo("detached");
            assertThat(metadata.began).containsExactly(observed.get());
            assertThat(metadata.cleaned).containsExactly(observed.get());
            assertThat(metadata.releases).isEqualTo(1);
            assertThat(observed.get().isClosed()).isTrue();
            observed.get().requireDrained();
            assertThatThrownBy(observed.get()::enterOperation).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void failedCleanupRetainsOriginalOwnerAndBoundsNewAdmission() {
        var metadata = new RecordingMetadata();
        metadata.failCleanup = true;
        var observed = new AtomicReference<ConnectorMetadataScope>();
        try (var compiler = new ConnectorMetadataCompilation(1)) {
            assertThatThrownBy(() -> compiler.execute(SESSION, session -> {
                var authority = ConnectorMetadataScope.require(session.getQueryAuthority().orElseThrow());
                observed.set(authority);
                authority.acquireMetadata("catalog", metadata::lease);
                return "not admitted";
            })).isInstanceOf(IllegalStateException.class);
            assertThat(observed.get().isClosed()).isTrue();
            assertThat(metadata.began).containsExactly(observed.get());
            assertThat(metadata.releases).isZero();
            assertThatThrownBy(() -> compiler.execute(SESSION, session -> {
                throw new AssertionError("Unfinished ownership must consume the only slot");
            })).hasMessageContaining("ownership limit");
            metadata.failCleanup = false;
            compiler.retryCleanup();
            assertThat(metadata.releases).isEqualTo(1);
            assertThat(metadata.cleaned).allMatch(scope -> scope == observed.get());
            assertThat(compiler.<String>execute(SESSION, session ->
                    session.getQueryAuthority().orElseThrow().queryId())).isNotEqualTo(observed.get().queryId());
        }
    }

    @Test
    void workFailureIsNotReplacedByCleanupFailure() {
        var metadata = new RecordingMetadata();
        metadata.failCleanup = true;
        var failure = new IllegalArgumentException("compile failed");
        try (var compiler = new ConnectorMetadataCompilation(1)) {
            assertThatThrownBy(() -> compiler.execute(SESSION, session -> {
                ConnectorMetadataScope.require(session.getQueryAuthority().orElseThrow())
                        .acquireMetadata("catalog", metadata::lease);
                throw failure;
            })).isSameAs(failure);
            assertThat(failure.getSuppressed()).hasSize(1);
            metadata.failCleanup = false;
            compiler.retryCleanup();
            assertThat(metadata.releases).isEqualTo(1);
        }
    }

    @Test
    void shutdownClosesAdmissionWithoutClaimingAnActiveCompilationDrained() throws Exception {
        var compiler = new ConnectorMetadataCompilation(1);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var future = executor.submit(() -> compiler.execute(SESSION, session -> {
                entered.countDown();
                await(release);
                return "complete";
            }));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(compiler::close).hasMessageContaining("unfinished scopes");
            assertThatThrownBy(() -> compiler.execute(SESSION, session -> "different"))
                    .hasMessageContaining("closing");
            release.countDown();
            assertThat(future.get(5, TimeUnit.SECONDS)).isEqualTo("complete");
            compiler.close();
            compiler.close();
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Timed out");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(failure);
        }
    }

    private static final class RecordingMetadata implements ConnectorMetadata {
        private final List<ConnectorQueryAuthority> began = new ArrayList<>();
        private final List<ConnectorQueryAuthority> cleaned = new ArrayList<>();
        private boolean failCleanup;
        private int releases;

        private ConnectorMetadataLease lease() {
            return new ConnectorMetadataLease() {
                @Override public ConnectorMetadata metadata() { return RecordingMetadata.this; }
                @Override public void release() { releases++; }
            };
        }
        @Override public void beginQuery(ConnectorQueryAuthority authority) { began.add(authority); }
        @Override public void cleanupQuery(ConnectorQueryAuthority authority) {
            cleaned.add(authority);
            if (failCleanup) throw new IllegalStateException("retained cleanup failed");
        }

        @Override public List<String> listSchemaNames(ConnectorSession s) { return List.of(); }
        @Override public List<SchemaTableName> listTables(ConnectorSession s, Optional<String> schema) { return List.of(); }
        @Override public ConnectorTableHandle getTableHandle(ConnectorSession s, SchemaTableName n) { return null; }
        @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession s, ConnectorTableHandle h) { return null; }
        @Override public Map<String, ColumnHandle> getColumnHandles(ConnectorSession s, ConnectorTableHandle h) { return Map.of(); }
        @Override public TableStatistics getTableStatistics(ConnectorSession s, ConnectorTableHandle h) { return TableStatistics.UNKNOWN; }
        @Override public void createSchema(ConnectorSession s, String schemaName, Map<String, String> properties) { throw new UnsupportedOperationException("createSchema not supported"); }
        @Override public Optional<Map<String, String>> schemaProperties(ConnectorSession s, String schemaName) { throw new SchemaNotFoundException(schemaName); }
    }
}
