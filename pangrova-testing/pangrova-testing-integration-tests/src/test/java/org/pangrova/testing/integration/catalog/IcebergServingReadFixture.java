package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;

import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.security.postgresql.policy.JdbcCurrentDirectRoleReader;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

final class IcebergServingReadFixture {
    private IcebergServingReadFixture() {}

    static List<DataSplit> splits(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            long snapshot) {
        var catalog = first.declaration();
        var host = new JdbcManagedSourceCatalog(db, catalog.deployment(), ignored -> first.owner(),
                new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(new JdbcCurrentDirectRoleReader()),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()));
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return Optional.empty(); }
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() { return Optional.of(host); }
        };
        var properties = new HashMap<>(catalog.properties());
        properties.put("native.storage.s3.access-key", "fixture");
        properties.put("native.storage.s3.secret-key", "fixture");
        var connector = new IcebergConnectorFactory().create("lake", properties, context);
        try {
            var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("reader", "lake",
                    "db", "UTC", "en", Map.of(), first.plan().tenant(), "", "historical-read"));
            var metadata = connector.getMetadata(session);
            var found = metadata.discoverRead(session, new SchemaTableName("db", "docs"));
            var selector = ((IcebergTableHandle) found.handle()).withSnapshotId(snapshot);
            var bound = found.binder().bind(session, selector, identity ->
                    assertThat(identity.orElseThrow().formatTableUuid()).isEqualTo(first.plan().tableUuid().toString()));
            metadata.validateReadBinding(session, bound);
            var splits = connector.getSplitManager().getBoundSplits(null, session, metadata, bound, null,
                    Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                var page = splits.getNextBatch(2).stream().map(CanonicalConnectorSplit::from).toList();
                assertThat(splits.isFinished()).isTrue();
                return page;
            } finally {
                splits.close();
            }
        } finally {
            connector.shutdown();
        }
    }
}
