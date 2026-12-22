package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;

import javax.sql.DataSource;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Original query owner sees the same empty SDK declaration across the first accepted publication. */
final class PaimonOriginalEmptyReadFixture implements AutoCloseable {
    private static final SchemaTableName NAME = new SchemaTableName("db", "docs");
    private final Connector connector;
    private final ConnectorMetadata metadata;
    private final CoordinatorTaskTracker tracker;
    private final ConnectorSession session;
    private final ConnectorReadSelection original;

    static PaimonOriginalEmptyReadFixture capture(DataSource db, CatalogDescriptor descriptor) {
        var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        var controls = new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections());
        var host = new JdbcManagedSourceCatalog(db, deployment, ignored -> {
            throw new AssertionError("Empty original query cannot dispatch a write");
        }, new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(), controls);
        var connector = new PaimonConnectorFactory().create(descriptor.name(), descriptor.properties(),
                new ConnectorContext() {
                    @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() {
                        return Optional.of(host);
                    }
                    @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
                        return Optional.empty();
                    }
                });
        var tracker = new CoordinatorTaskTracker();
        ConnectorQueryAuthority owner = tracker.openQueryIssuance(UUID.randomUUID().toString());
        var session = new ConnectorSession() {
            @Override public String getUser() { return "alice"; }
            @Override public Optional<String> getCatalog() { return Optional.of(descriptor.name()); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(owner); }
        };
        var metadata = connector.getMetadata(session);
        metadata.beginQuery(owner);
        try {
            var discovered = metadata.discoverRead(session, NAME);
            var original = discovered.binder().bind(session, discovered.handle(), null);
            assertThat(original.state()).isEqualTo(ReadSnapshotState.EMPTY);
            assertThat(original.snapshotId()).isEmpty();
            var result = new PaimonOriginalEmptyReadFixture(connector, metadata, tracker, session, original);
            result.verifyOriginal();
            return result;
        } catch (RuntimeException | Error failure) {
            try {
                release(connector, metadata, tracker, owner);
            } catch (RuntimeException | Error close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    private PaimonOriginalEmptyReadFixture(Connector connector, ConnectorMetadata metadata,
            CoordinatorTaskTracker tracker, ConnectorSession session, ConnectorReadSelection original) {
        this.connector = connector;
        this.metadata = metadata;
        this.tracker = tracker;
        this.session = session;
        this.original = original;
    }

    private void verifyOriginal() {
        metadata.validateReadBinding(session, original);
        assertThat(metadata.bindRead(session, original.handle())).isEqualTo(original);
        var splits = connector.getSplitManager().getSplits(null, session, original.handle(),
                DynamicFilter.ALL, Constraint.EMPTY);
        try {
            assertThat(splits.getNextBatch(16)).isEmpty();
            assertThat(splits.isFinished()).isTrue();
        } finally {
            splits.close();
        }
    }

    void verifyAfterFirstAppend() {
        verifyOriginal();
        var discovered = metadata.discoverRead(session, NAME);
        var fresh = discovered.binder().bind(session, discovered.handle(), null);
        assertThat(fresh.state()).isEqualTo(ReadSnapshotState.SNAPSHOT);
        assertThat(fresh.snapshotId()).hasValue(1L);
    }

    private static void release(Connector connector, ConnectorMetadata metadata, CoordinatorTaskTracker tracker,
            ConnectorQueryAuthority owner) {
        try {
            tracker.sealQueryIssuance(owner.queryId());
            assertThat(tracker.tryClaimQueryCleanup(owner.queryId())).isTrue();
            metadata.cleanupQuery(owner);
            tracker.retireQueryIssuance(owner.queryId());
        } finally {
            connector.shutdown();
        }
    }

    @Override public void close() {
        release(connector, metadata, tracker, session.getQueryAuthority().orElseThrow());
    }
}
