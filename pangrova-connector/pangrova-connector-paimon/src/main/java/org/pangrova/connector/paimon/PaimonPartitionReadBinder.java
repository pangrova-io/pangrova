package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.system.PartitionsTable;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorDerivedQuery;
import org.pangrova.connector.api.metadata.table.ConnectorDerivedTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;

import java.util.List;
import java.util.Optional;

/** Paimon filesystem catalog statistics grouped on the retained manifest's typed binary partition. */
final class PaimonPartitionReadBinder {
    private PaimonPartitionReadBinder() {}

    private static final String QUERY = """
            SELECT ANY_VALUE(partition_label) AS "partition", SUM(record_count) AS record_count,
                   SUM(file_size_in_bytes) AS file_size_in_bytes, SUM(data_file_count) AS file_count,
                   MAX(creation_time) AS last_update_time, CAST(NULL AS TIMESTAMP) AS created_at,
                   CAST(NULL AS VARCHAR) AS created_by, CAST(NULL AS VARCHAR) AS updated_by,
                   CAST(NULL AS VARCHAR) AS options, MAX(total_buckets) AS total_buckets,
                   FALSE AS done,
                   CASE WHEN COUNT(dv_cardinality) = COUNT(*) THEN SUM(dv_cardinality)
                        ELSE CAST(NULL AS BIGINT) END AS deleted_record_count
            FROM pg_partition_files GROUP BY partition_identity HAVING SUM(data_file_count) > 0
            """;

    record Handle(PaimonTableHandle base, Optional<ConnectorReadSelection> input)
            implements ConnectorDerivedTableHandle {
        static Handle selector(PaimonTableHandle base) { return new Handle(base, Optional.empty()); }

        String tableName() { return base.tableName() + "$partitions"; }

        ConnectorTableMetadata metadata() {
            var columns = PaimonTypeMapper.toPangrovaColumns(PartitionsTable.TABLE_TYPE);
            return new ConnectorTableMetadata(new SchemaTableName(base.schemaName(), tableName()),
                    columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, java.util.Map.of());
        }

        @Override public ConnectorDerivedQuery derivedQuery() {
            return query(input.orElseThrow());
        }

        @Override public Handle withTimeTravelSnapshot(String token) {
            return selector(base.withTimeTravelSnapshot(token));
        }
    }

    static ConnectorReadSelection bind(Catalog catalog, Handle selector,
            PaimonPartitionDeletionIndex.Admission admission) {
        if (selector.input().isPresent()) {
            PaimonFilesReadBinder.validate(catalog, selector.input().orElseThrow(), admission);
        }
        var input = selector.input().orElseGet(() -> PaimonFilesReadBinder.bind(catalog,
                PaimonFilesTableHandle.partitionEntries(selector.base()), admission));
        var bound = new Handle(selector.base(), Optional.of(input));
        var statistics = input.state() == ReadSnapshotState.EMPTY ? input.statistics() : TableStatistics.UNKNOWN;
        return new ConnectorReadSelection(bound, new ConnectorTableReadMetadata(bound.metadata(),
                TableDeclarationEvidence.EXACT), statistics, input.state(), input.snapshotId(),
                identity(input), Optional.empty(), Optional.empty(), Optional.empty());
    }

    static void validate(Catalog catalog, Handle handle, ConnectorReadSelection binding,
            PaimonPartitionDeletionIndex.Admission admission) {
        var input = handle.input().orElseThrow();
        if (!identity(input).equals(binding.sourceIdentity())) {
            throw new IllegalStateException("Paimon partition selection changed");
        }
        PaimonFilesReadBinder.validate(catalog, input, admission);
    }

    static ConnectorDerivedQuery query(ConnectorReadSelection input) {
        return new ConnectorDerivedQuery(QUERY, List.of(new ConnectorDerivedQuery.Input("pg_partition_files", input)));
    }

    static String identity(ConnectorReadSelection input) {
        return Sha256Digests.sha256Hex(QUERY + "\0" + input.sourceIdentity());
    }

    static void requireSupported(Catalog catalog, FileStoreTable table, PaimonFilesTableHandle selector) {
        var source = catalog instanceof CachingCatalog cached ? cached.wrapped() : catalog;
        if (!(source instanceof FileSystemCatalog) && selector.baseTable().snapshotId().isEmpty()) {
            throw new IllegalArgumentException("Current Paimon partitions require filesystem catalog metadata");
        }
        requirePartitionTypes(table);
    }

    static void requirePartitionTypes(FileStoreTable table) {
        // Legacy object-to-string conversion differs from SQL casts on temporal and binary types.
        for (var type : table.schema().logicalPartitionType().getFieldTypes()) {
            switch (type.getTypeRoot()) {
                case CHAR, VARCHAR, BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, DOUBLE, DECIMAL -> { }
                case DATE, TIME_WITHOUT_TIME_ZONE, TIMESTAMP_WITHOUT_TIME_ZONE -> {
                    if (table.coreOptions().legacyPartitionName()) {
                        throw new IllegalArgumentException("Legacy temporal Paimon partition naming is unsupported");
                    }
                }
                default -> throw new IllegalArgumentException("Unsupported Paimon partition naming type " + type);
            }
        }
    }
}
