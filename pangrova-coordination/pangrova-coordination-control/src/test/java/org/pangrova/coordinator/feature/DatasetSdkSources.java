package org.pangrova.coordinator.feature;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogHealthStatus;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

final class DatasetSdkSources {
    private DatasetSdkSources() {}

    static final class FixtureCatalog implements CatalogHandle {
        private final CatalogDescriptor descriptor;
        private final java.util.function.Function<ConnectorSession,
                org.pangrova.connector.api.metadata.ConnectorMetadata> metadata;
        private final org.pangrova.connector.api.metadata.ConnectorSplitManager manager;
        private CatalogState state = CatalogState.ACTIVE;

        FixtureCatalog(CatalogDescriptor descriptor, java.util.function.Function<ConnectorSession,
                org.pangrova.connector.api.metadata.ConnectorMetadata> metadata,
                org.pangrova.connector.api.metadata.ConnectorSplitManager manager) {
            this.descriptor = descriptor;
            this.metadata = metadata;
            this.manager = manager;
        }

        @Override public CatalogDescriptor getDescriptor() { return descriptor; }
        @Override public CatalogState getState() { return state; }
        @Override public void setState(CatalogState value) { state = value; }
        @Override public org.pangrova.connector.api.metadata.ConnectorMetadata getMetadata(ConnectorSession session) {
            return metadata.apply(session);
        }
        @Override public org.pangrova.connector.api.metadata.ConnectorSplitManager getSplitManager() { return manager; }
        @Override public org.pangrova.connector.api.data.ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException();
        }
        @Override public CatalogHealthStatus checkHealth() { return CatalogHealthStatus.healthy(); }
        @Override public void shutdown() { }
    }

    record Selected(Source source, TableIdentity identity, ConnectorReadSelection selection, String table) {}

    static Selected createSource(HadoopCatalog catalog, IcebergMetadata metadata, ConnectorSession session,
            String name) throws Exception {
        var table = catalog.createTable(TableIdentifier.of("raw", name),
                new org.apache.iceberg.Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
        return selectSource(metadata, session, name, Long.toString(append(table, "fixture", 7L)));
    }

    static long append(Table table, String file, long value) throws Exception {
        var writer = Parquet.<org.apache.iceberg.data.Record>writeData(table.io().newOutputFile(
                        table.location() + "/data/" + file + ".parquet"))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(PartitionSpec.unpartitioned()).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", value);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
    }

    static Selected selectSource(IcebergMetadata metadata, ConnectorSession session,
            String name, String snapshot) {
        var handle = metadata.getTableHandle(session, new SchemaTableName("raw", name));
        var identity = metadata.getTableIdentity(session, handle).orElseThrow();
        var selection = metadata.bindReadWithIdentityCheck(session, handle, handle.withTimeTravelSnapshot(snapshot),
                observed -> assertThat(observed).contains(identity));
        metadata.validateReadBinding(session, selection);
        assertThat(selection.snapshotId().orElseThrow()).isEqualTo(Long.parseLong(snapshot));
        var source = new Source("lake.raw." + name, snapshot,
                identity.format(), identity.formatTableUuid(), identity.location(), identity.schemaFingerprint());
        return new Selected(source, identity, selection, name);
    }

    static TrainingDatasetVersion logical(Key key, Map<String, String> selectors, AuthorizedRelation relation,
            String query, Instant created, Instant retention) {
        var schema = new java.util.LinkedHashMap<String, String>();
        for (int i = 0; i < relation.outputNames().size(); i++) {
            schema.put(relation.outputNames().get(i), relation.outputTypeNames().get(i));
        }
        var lineage = selectors.keySet().stream().sorted().toList();
        String definition = CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of(
                "read_strategy", "SNAPSHOT", "source_query", query, "source_snapshots", selectors,
                "schema", schema, "lineage", lineage, "retention_until_epoch_ms", retention.toEpochMilli()));
        return new TrainingDatasetVersion(key.id(), key.version(), "owner", selectors, Map.of(), null,
                relation.planBytes(), Sha256Digests.sha256Hex(relation.planBytes()), FeatureSplitKind.ALL, 0,
                "{\"kind\":\"ALL\"}", CanonicalJsonMapper.writeValueAsStringUnchecked(schema),
                CanonicalJsonMapper.writeValueAsStringUnchecked(lineage), definition,
                Sha256Digests.sha256Hex(definition), created);
    }

}
