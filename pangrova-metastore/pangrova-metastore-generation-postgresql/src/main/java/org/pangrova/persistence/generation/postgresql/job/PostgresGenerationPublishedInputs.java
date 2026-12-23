package org.pangrova.persistence.generation.postgresql.job;

import org.pangrova.persistence.generation.postgresql.query.PostgresGenerationQueries;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.protocol.v2.DataSplit;

import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PublishedInput;

import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.codec.execution.GenerationSourceAllocation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate.PublicationRead;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.pangrova.generation.api.constants.GenerationOutputTypeIds.TEXT_INDEX;
import static org.pangrova.generation.api.constants.GenerationOutputTypeIds.GENERATED_COLUMN_VALUES;
import static org.pangrova.generation.api.constants.GenerationOutputTypeIds.TABULAR_EXPORT;
import static org.pangrova.generation.api.constants.GenerationOutputTypeIds.VECTOR_INDEX;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;

/** Same-connection immutable publication reads, shared by query resolution and durable claim preparation. */
final class PostgresGenerationPublishedInputs {
    private static final PostgresGenerationQueries INPUTS = new PostgresGenerationQueries();
    private static final String PUBLISHED_MANIFEST =
            "SELECT * FROM artifact_build_jobs WHERE tenant_id=? AND artifact_id=? "
                    + "AND staging_generation=? AND source_snapshot=? AND state='PUBLISHED'";
    private static final String LOCKED_PUBLISHED_MANIFEST = PUBLISHED_MANIFEST + " FOR SHARE";

    private PostgresGenerationPublishedInputs() {}

    static Optional<GenerationManifest> findManifest(Connection connection, String tenantId,
            String artifactId, String generation, String sourceSnapshot, boolean lock) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                lock ? LOCKED_PUBLISHED_MANIFEST : PUBLISHED_MANIFEST)) {
            statement.setString(1, tenantId);
            statement.setString(2, artifactId);
            statement.setString(3, generation);
            statement.setString(4, sourceSnapshot);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                String manifestSha = result.getString("manifest_sha256");
                Instant publishedAt = getInstant(result, "published_at");
                if (manifestSha == null || publishedAt == null) {
                    throw new IllegalStateException(
                            "published artifact is missing its immutable manifest identity");
                }
                return Optional.of(new GenerationManifest(
                        result.getString("tenant_id"), result.getString("job_id"),
                        result.getString("artifact_id"),
                        result.getString("artifact_type"),
                        result.getString("staging_generation"),
                        result.getString("source_id"), result.getString("source_snapshot"),
                        GenerationExecutionKind.valueOf(
                                result.getString("execution_kind")),
                        new GenerationDependencySet(
                                INPUTS.loadJobDependencies(
                                        connection, tenantId, result.getString("job_id")),
                                result.getString("dependency_set_sha256")),
                        GenerationEmptyPartitionPolicy.valueOf(
                                result.getString("empty_partition_policy")),
                        result.getString("format_id"),
                        result.getInt("format_major"), result.getInt("format_minor"),
                        result.getString("schema_sha256"), result.getString("writer_build_id"),
                        "metadata://artifact-generation/" + manifestSha, manifestSha,
                        result.getLong("published_object_count"),
                        result.getLong("published_row_count"),
                        result.getLong("published_total_bytes"), publishedAt));
            }
        }
    }

    /** Reads publication evidence once for the union of requested sources, then verifies each page separately. */
    static List<Map<PublicationRead, PublishedInput>> load(Connection connection,
            GenerationTransactionAuthority authorization, GenerationJob consumer, GenerationDispatchSpec dispatch,
            String executionId, List<PublicationRead> reads,
            List<List<GenerationSplit>> partitionSplits)
            throws SQLException {
        requireGeneratedAnnPointer(consumer, reads);
        if (reads.isEmpty()) return Collections.nCopies(partitionSplits.size(), Map.of());
        String tenantId = consumer.tenantId();
        var requested = partitionSplits.stream().flatMap(List::stream).map(GenerationSplit::dataObjectId)
                .distinct().sorted().toList();
        var result = new ArrayList<Map<PublicationRead, PublishedInput>>(partitionSplits.size());
        for (int i = 0; i < partitionSplits.size(); i++) result.add(new HashMap<>());
        for (var read : reads) {
            var manifest = findManifest(connection, tenantId, read.artifactId(), read.generation(),
                    read.sourceSnapshot(), true).orElseThrow(
                            () -> new IllegalStateException("Pinned publication is absent"));
            if (manifest.artifactId().startsWith("training-dataset/")
                    && org.pangrova.generation.api.constants.GenerationOutputTypeIds.TABULAR_EXPORT
                            .equals(manifest.artifactType())) {
                throw new IllegalStateException("Training Dataset requires an exact fenced range-read lease");
            }
            if (!manifest.sourceId().equals(read.sourceId())
                    || !manifest.manifestSha256().equals(read.manifestSha256())) {
                throw new IllegalStateException("Pinned stage publication identity or digest differs");
            }
            if (VECTOR_INDEX.equals(manifest.artifactType()) || TEXT_INDEX.equals(manifest.artifactType())) {
                PostgresSnapshotPinLedger.retainForExecution(connection, tenantId, read.artifactId(),
                        read.generation(), read.sourceSnapshot(), executionId);
            }
            if (GENERATED_COLUMN_VALUES.equals(manifest.artifactType())) {
                if (VECTOR_INDEX.equals(consumer.artifactType())) {
                    retainGeneratedAnn(connection, authorization, consumer, dispatch, executionId,
                            manifest, partitionSplits);
                } else {
                    retainGeneratedExport(connection, consumer, dispatch, executionId, manifest, partitionSplits);
                }
            }
            loadPublicationWindow(connection, tenantId, manifest, read, requested, partitionSplits, result);
        }
        return result.stream().map(Map::copyOf).toList();
    }

    static void requireGeneratedAnnPointer(GenerationJob consumer, List<PublicationRead> reads) {
        var composite = consumer.dependencySet().nativeGeneratedVectorIdentity(
                consumer.sourceId(), consumer.sourceSnapshot());
        if (composite.isEmpty()) return;
        var input = composite.orElseThrow().publication();
        var exact = new PublicationRead(input.artifactId(), input.generation(), consumer.sourceId(),
                consumer.sourceSnapshot(), input.manifestSha256());
        if (!reads.equals(List.of(exact))) {
            throw new IllegalStateException("Generated ANN requires its exact frozen stage publication pointer");
        }
    }

    private static void retainGeneratedAnn(Connection connection, GenerationTransactionAuthority authorization,
            GenerationJob consumer, GenerationDispatchSpec dispatch, String executionId, GenerationManifest manifest,
            List<List<GenerationSplit>> partitionSplits) throws SQLException {
        var expected = requireGeneratedAnnConsumer(consumer, dispatch, executionId, manifest);
        var original = authorization.requireCurrent(connection, manifest.tenantId(), manifest.jobId());
        requireGeneratedAnnProducer(manifest, original, dispatch, expected.publication());
        String originalTarget = GeneratedValueSnapshotPinLedger.originalPublishedTarget(connection, manifest);
        if (!originalTarget.equals(expected.publication().targetColumn())) {
            throw new IllegalStateException("Generated ANN target differs from its original published target");
        }
        String deployment = generatedInputDeployment(consumer, manifest.sourceId(), partitionSplits);
        PostgresSnapshotPinLedger.requireBoundIndexForRead(connection, consumer, dispatch);
        GeneratedValueSnapshotPinLedger.retainForExecution(connection, manifest.tenantId(), manifest.jobId(),
                manifest.artifactId(), manifest.generation(), manifest.sourceId(), manifest.sourceSnapshot(),
                deployment, expected.source(), executionId);
    }

    static GenerationDependencySet.NativeGeneratedVectorIdentity requireGeneratedAnnConsumer(
            GenerationJob consumer, GenerationDispatchSpec dispatch, String executionId, GenerationManifest manifest) {
        var identity = consumer.dependencySet().nativeGeneratedVectorIdentity(
                consumer.sourceId(), consumer.sourceSnapshot()).orElseThrow(() ->
                        new IllegalStateException("Generated ANN requires its exact composite input"));
        var expected = identity.publication();
        if (consumer.executionKind() != GenerationExecutionKind.BUILD || !VECTOR_INDEX.equals(consumer.artifactType())
                || !consumer.sourceId().equals(manifest.sourceId())
                || !consumer.sourceSnapshot().equals(manifest.sourceSnapshot())
                || !consumer.tenantId().equals(manifest.tenantId()) || !consumer.jobId().equals(dispatch.jobId())
                || !consumer.tenantId().equals(dispatch.tenantId())
                || !new GenerationJobKey(consumer.tenantId(), consumer.jobId()).executionId().equals(executionId)
                || !matchesGeneratedAnnPublication(manifest, identity)) {
            throw new IllegalStateException("Generated ANN differs from its original retained publication");
        }
        requireRawGeneratedTarget(dispatch, manifest, expected);
        return identity;
    }

    private static boolean matchesGeneratedAnnPublication(GenerationManifest manifest,
            GenerationDependencySet.NativeGeneratedVectorIdentity identity) {
        var expected = identity.publication();
        return expected.artifactId().equals(manifest.artifactId())
                && expected.generation().equals(manifest.generation())
                && Sha256Digests.equalSha256(expected.manifestSha256(), manifest.manifestSha256())
                && manifest.dependencySet().nativeSourceIdentity(manifest.sourceId(), manifest.sourceSnapshot())
                        .filter(identity.source()::equals).isPresent();
    }

    private static void requireRawGeneratedTarget(GenerationDispatchSpec dispatch,
            GenerationManifest manifest, GenerationDependencySet.GeneratedVectorPublication expected) {
        var selected = dispatch.authorizationScope().permissions().stream()
                .filter(permission -> permission.privilege() == Privilege.SELECT
                        && permission.table().toString().equals(manifest.sourceId())
                        && permission.readMode() == AuthorizedReadMode.RAW_READ
                        && permission.columns().contains(expected.targetColumn())).toList();
        if (selected.size() != 1) {
            throw new IllegalStateException("Generated ANN lacks permission on its exact original vector column");
        }
    }

    static void requireGeneratedAnnProducer(GenerationManifest manifest, GenerationDispatchSpec original,
            GenerationDispatchSpec consumer, GenerationDependencySet.GeneratedVectorPublication expected) {
        var declaration = original.authorizationScope().definitionSnapshot().orElseThrow(() ->
                new IllegalStateException("Generated ANN source has no original model declaration")).declaration();
        if (!manifest.jobId().equals(original.jobId()) || !manifest.tenantId().equals(original.tenantId())
                || !manifest.sourceId().equals(declaration.table().toString())
                || !Sha256Digests.equalSha256(expected.schemaSha256(), declaration.schemaSha256())
                || !Sha256Digests.equalSha256(expected.generatedColumnsSha256(),
                        declaration.generatedColumnsSha256())) {
            throw new IllegalStateException("Generated ANN source declaration differs from its original publisher");
        }
        var models = consumer.stageGraph().modelSnapshots();
        if (models.size() != 1 || !original.stageGraph().modelSnapshots().contains(models.get(0))) {
            throw new IllegalStateException("Generated ANN model differs from its original publisher");
        }
        var model = models.get(0);
        String deployment = model.deploymentVersion().startsWith("sha256:")
                ? model.deploymentVersion().substring("sha256:".length()) : model.deploymentVersion();
        if (!Sha256Digests.equalSha256(expected.modelArtifactSha256(), deployment)
                || !Sha256Digests.equalSha256(expected.modelSignatureSha256(), model.signature())
                || !usesOriginalModel(original, model)) {
            throw new IllegalStateException("Generated ANN model identity differs from its original publisher");
        }
    }

    private static boolean usesOriginalModel(GenerationDispatchSpec original,
            org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot model) {
        if (original.stageGraph().stages().size() != 1) return false;
        try {
            var stage = original.stageGraph().requireStage(0);
            var invoked = org.pangrova.protocol.v2.OperatorBindingSet.parseFrom(stage.bindingSetBytes())
                    .getBindingsList().stream().filter(org.pangrova.protocol.v2.OperatorBinding::hasModel).toList();
            if (invoked.size() != 1) return false;
            var binding = invoked.get(0);
            var ref = binding.getModel().getModel();
            return org.pangrova.protocol.capability.CapabilityIdentities.matches(binding.getCapability(),
                    org.pangrova.protocol.capability.BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                    && model.logicalName().equals(ref.getId()) && model.deploymentVersion().equals(ref.getVersion())
                    && Sha256Digests.equalSha256(model.signature(),
                            java.util.HexFormat.of().formatHex(ref.getSignatureSha256().toByteArray()));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Generated ANN producer has malformed frozen bindings", malformed);
        }
    }

    /** Only one exact relational source may consume a generated publication through this initial boundary. */
    private static void retainGeneratedExport(Connection connection, GenerationJob consumer,
            GenerationDispatchSpec dispatch, String executionId, GenerationManifest manifest,
            List<List<GenerationSplit>> partitionSplits) throws SQLException {
        var allocation = GenerationSourceAllocation.of(consumer);
        if (!TABULAR_EXPORT.equals(consumer.artifactType())
                || consumer.executionKind() != GenerationExecutionKind.EXPORT
                || !consumer.sourceId().equals(manifest.sourceId())
                || !consumer.sourceSnapshot().equals(manifest.sourceSnapshot()) || allocation.isVector()
                || !consumer.jobId().equals(dispatch.jobId()) || !consumer.tenantId().equals(dispatch.tenantId())
                || !new GenerationJobKey(consumer.tenantId(), consumer.jobId()).executionId().equals(executionId)) {
            throw new IllegalStateException("Generated stage read lacks its exact retained export consumer");
        }
        String deployment = generatedInputDeployment(consumer, manifest.sourceId(), partitionSplits);
        GeneratedValueSnapshotPinLedger.retainForDurableExport(connection, manifest, dispatch, deployment, executionId);
    }

    private static String generatedInputDeployment(GenerationJob consumer, String source,
            List<List<GenerationSplit>> partitionSplits) {
        var allocation = GenerationSourceAllocation.of(consumer);
        String deployment = null;
        for (var partition : partitionSplits) {
            List<DataSplit> splits = allocation.decode(partition, List.of(source), true);
            for (var split : splits) {
                if (!split.hasCatalog()) {
                    throw new IllegalStateException("Generated input lacks its exact catalog deployment");
                }
                String actual = Sha256Digests.sha256Hex(split.getCatalog().toByteArray());
                if (deployment != null && !deployment.equals(actual)) {
                    throw new IllegalStateException("Generated input spans different catalog deployments");
                }
                deployment = actual;
            }
        }
        if (deployment == null) {
            throw new IllegalStateException("Generated input lacks its original source coverage");
        }
        return deployment;
    }

    /** The already-fenced current catalog decoration is the only permitted historical split difference. */
    private static boolean sameGeneratedPhysicalSplit(GenerationSplit actual, GenerationSplit original) {
        if (original == null) return false;
        try {
            var selected = org.pangrova.protocol.v2.DataSplit.parseFrom(actual.canonicalSplitBytes());
            var published = org.pangrova.protocol.v2.DataSplit.parseFrom(original.canonicalSplitBytes());
            return selected.hasCatalog() && (!published.hasCatalog()
                    || published.getCatalog().equals(selected.getCatalog()))
                    && selected.toBuilder().clearCatalog().build().equals(published.toBuilder().clearCatalog().build())
                    && org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(selected)
                            .equals(org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(published));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Durable generated publication has malformed canonical split", malformed);
        }
    }

    private static void loadPublicationWindow(Connection connection, String tenantId, GenerationManifest manifest,
            PublicationRead read, List<String> requested, List<List<GenerationSplit>> partitionSplits,
            List<Map<PublicationRead, PublishedInput>> result) throws SQLException {
        // Re-read the generated publication's own original graph on the claim connection.
        var originalDispatch = org.pangrova.generation.api.constants.GenerationOutputTypeIds.GENERATED_COLUMN_VALUES
                .equals(manifest.artifactType()) ? Optional.of(INPUTS.findDispatchSpec(
                        connection, tenantId, manifest.jobId()).orElseThrow(() ->
                                new IllegalStateException("Generated publication lacks its original durable graph")))
                        : Optional.<org.pangrova.generation.api.job.GenerationDispatchSpec>empty();
        Map<String, List<GenerationOutput>> bySource = new HashMap<>();
        var generationOutputs = new ArrayList<GenerationOutput>();
        for (var output : PostgresGenerationOutputQueries.loadLockedPublishedOutputs(
                connection, tenantId, manifest.jobId(), requested)) {
            if (output.scope() == GenerationOutputScope.SOURCE_OBJECT) {
                bySource.computeIfAbsent(output.sourceObjectId(), ignored -> new ArrayList<>()).add(output);
            } else {
                generationOutputs.add(output);
            }
        }
        boolean generated = GENERATED_COLUMN_VALUES.equals(manifest.artifactType());
        var sourceIds = bySource.keySet().stream().sorted().toList();
        var checksums = generated ? Map.<String, String>of()
                : PostgresGenerationOutputQueries.loadLockedPublishedSplitChecksums(
                        connection, tenantId, manifest.jobId(), sourceIds);
        var generatedSplits = generated ? PostgresGenerationOutputQueries.loadPublishedSourceSplits(
                connection, tenantId, manifest.jobId(), sourceIds) : Map.<String, GenerationSplit>of();
        for (int i = 0; i < partitionSplits.size(); i++) {
            var covered = new LinkedHashSet<String>();
            var outputs = new ArrayList<>(generationOutputs);
            for (var split : partitionSplits.get(i)) {
                var scoped = bySource.get(split.dataObjectId());
                if (scoped == null) continue;
                if (!covered.add(split.dataObjectId())) {
                    throw new IllegalStateException("Durable publication inputs repeat a physical source object");
                }
                boolean exact = generated ? sameGeneratedPhysicalSplit(split, generatedSplits.get(split.dataObjectId()))
                        : split.splitSha256().equalsIgnoreCase(checksums.get(split.dataObjectId()));
                if (!exact) {
                    throw new IllegalStateException(
                            "Pinned artifact source allocation differs from durable task inputs");
                }
                outputs.addAll(scoped);
            }
            if (generated && covered.size() != partitionSplits.get(i).size()) {
                throw new IllegalStateException("Generated export publication does not cover its exact source page");
            }
            result.get(i).put(read, new PublishedInput(manifest, outputs, covered, originalDispatch));
        }
    }
}
