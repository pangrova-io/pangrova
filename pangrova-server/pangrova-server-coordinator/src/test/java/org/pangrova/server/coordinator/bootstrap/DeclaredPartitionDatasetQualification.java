package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain.write;

/** Internal fixture over a running Coordinator with genuine independently verified role artifacts. */
public final class DeclaredPartitionDatasetQualification {
    private static final String DATASET = "declared_partition_qualification";
    private static final Duration TIMEOUT = Duration.ofMinutes(3);

    private DeclaredPartitionDatasetQualification() {}

    public record Input(UserIdentity actor, String tenant, String catalog, String schema, String table,
            long snapshot, boolean empty) {
        public Input {
            java.util.Objects.requireNonNull(actor);
            if (tenant == null || tenant.isBlank() || snapshot <= 0
                    || !simpleName(catalog) || !simpleName(schema) || !simpleName(table)) {
                throw new IllegalArgumentException("Expected one bounded accepted source fixture");
            }
        }
    }

    private static boolean simpleName(String value) {
        return value != null && value.matches("[a-z][a-z0-9_]{0,63}");
    }

    public static void exercise(CoordinatorBootstrap coordinator, Input input, Path root) throws Exception {
        var enrollment = coordinator.retainedSelectedOssDataset().orElseThrow(
                () -> new IllegalStateException("Expected the original selected read role at trusted startup"));
        var trace = new OtelExecutionTraceContextFactory().capture();
        var caller = new QuerySession(UUID.randomUUID().toString(),
                Map.of("catalog", input.catalog(), "schema", input.schema()), input.actor(), input.tenant(),
                Optional.empty(), trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var services = coordinator.datasetQualificationServices();
        var name = Identifier.of(input.catalog(), input.schema(), DATASET);
        var key = TrainingDatasetStatementService.key(name, 1, caller);
        var source = input.catalog() + "." + input.schema() + "." + input.table();
        var definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(source, Long.toString(input.snapshot())),
                "source_query", "SELECT id FROM " + source,
                "schema", Map.of("id", "INTEGER"), "lineage", List.of(source),
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "SNAPSHOT"));
        var statement = new CreateTrainingDatasetStatement(name, 1, false, definition);
        var created = enrollment.enroll(statement, caller)
                .toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        if (created.state() != TrainingDatasetState.DEFINED || created.pinState() != TrainingDatasetPinState.ABSENT) {
            throw new IllegalStateException("Declared partition enrollment must precede pinning and publication");
        }
        var published = enrollment.publish(key, caller)
                .toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        if (published.state() != TrainingDatasetState.PUBLISHED || published.pinState() != TrainingDatasetPinState.PINNED) {
            throw new IllegalStateException("Declared partition did not publish under its original owner");
        }
        var replay = enrollment.publish(key, caller)
                .toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        var manifest = published.readManifestSha256().orElseThrow();
        if (!replay.readManifestSha256().filter(manifest::equals).isPresent()) {
            throw new IllegalStateException("Retry changed the original immutable publication");
        }
        var members = services.reads().discoverPhysicalMembers(key, manifest, Optional.empty(), 1, caller)
                .toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        write(root.resolve("members.json"), members);
        if (input.empty() != members.checkpointTokens().isEmpty()) {
            throw new IllegalStateException("Native members disagree with accepted manifest cardinality");
        }
        if (!input.empty()) {
            var from = DatasetPhysicalSplitPlan.Checkpoint.fromToken(members.checkpointTokens().get(0));
            var page = services.reads().openPhysicalPage(key, manifest, from, 1, Optional.empty(), caller)
                    .toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            write(root.resolve("flight-page.json"), page);
        }
        Files.createFile(root.resolve("ready"));
    }
}
