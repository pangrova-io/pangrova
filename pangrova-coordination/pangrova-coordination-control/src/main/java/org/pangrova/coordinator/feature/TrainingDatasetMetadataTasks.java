package org.pangrova.coordinator.feature;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.DescribeTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.RetireTrainingDatasetStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** SQL metadata operations use the same durable lifecycle as the dataset read API. */
public final class TrainingDatasetMetadataTasks {
    private static final ObjectMapper JSON = JsonMapperFactory.create();
    private static final String SOURCE_VERSIONS = "source_versions_json";

    private TrainingDatasetMetadataTasks() {}

    /** Installs versioned dataset handlers in the existing authenticated metadata dispatcher. */
    public static void register(MetadataExecutionFactory factory, TrainingDatasetStatementService service) {
        Objects.requireNonNull(factory);
        Objects.requireNonNull(service);
        factory.registerTask(CreateTrainingDatasetStatement.class,
                (MetadataTask<CreateTrainingDatasetStatement>) (statement, context) ->
                        row(service.create(statement, context.session()), StatementCategory.DDL));
        factory.registerTask(PublishTrainingDatasetStatement.class,
                (MetadataTask<PublishTrainingDatasetStatement>) (statement, context) ->
                        row(service.publish(statement, context.session()), StatementCategory.DDL));
        factory.registerTask(DescribeTrainingDatasetStatement.class,
                (MetadataTask<DescribeTrainingDatasetStatement>) (statement, context) ->
                        describeRow(service.describeVersion(TrainingDatasetStatementService.key(
                                statement.datasetName(), statement.version(), context.session()), context.session())));
        factory.registerTask(RetireTrainingDatasetStatement.class,
                (MetadataTask<RetireTrainingDatasetStatement>) (statement, context) ->
                        row(service.retire(TrainingDatasetStatementService.key(statement.datasetName(),
                                statement.version(), context.session()), context.session()), StatementCategory.DDL));
    }

    private static StatementResult describeRow(TrainingDatasetStatementService.VersionDescription description) {
        var status = row(description.version(), StatementCategory.SHOW);
        try {
            // Append only the existing authorized logical lineage projection; the DDL receipts retain their shape.
            var row = status.rows().get(0).withColumn(SOURCE_VERSIONS,
                    new ColumnValue.StringValue(JSON.writeValueAsString(description.sourceVersions())));
            var columns = new ArrayList<>(status.columnNames());
            columns.add(SOURCE_VERSIONS);
            return new StatementResult(List.of(row), columns, status.mutatedTable(), status.category(),
                    Map.of(SOURCE_VERSIONS, PangrovaType.VARCHAR));
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Could not encode Dataset source versions", failure);
        }
    }

    private static StatementResult row(Version version, StatementCategory category) {
        var key = version.definition().key();
        var columns = List.of("catalog_name", "schema_name", "dataset_name", "version", "state",
                "read_strategy", "job_id", "generation", "manifest_sha256", "schema_sha256", "row_count",
                "retention_until_epoch_ms");
        var result = TypedRow.builder()
                .putString("catalog_name", key.id().catalogName())
                .putString("schema_name", key.id().schemaName())
                .putString("dataset_name", key.id().datasetName())
                .putLong("version", key.version())
                .putString("state", version.state().name())
                .putString("read_strategy", version.definition().strategy().name())
                .putString("job_id", version.export().map(export -> export.jobId()).orElse(null))
                .putString("generation", version.export().map(export -> export.generation()).orElse(null))
                .putString("manifest_sha256", version.readManifestSha256().orElse(null))
                .putString("schema_sha256", version.definition().outputSchemaSha256())
                .putRaw("row_count", version.published().map(value -> value.rowCount()).orElse(null))
                .putLong("retention_until_epoch_ms", version.definition().retentionUntil().toEpochMilli()).build();
        return new StatementResult(List.of(result), columns, null, category);
    }
}
