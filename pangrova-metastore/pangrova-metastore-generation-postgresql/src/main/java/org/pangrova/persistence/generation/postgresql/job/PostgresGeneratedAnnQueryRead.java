package org.pangrova.persistence.generation.postgresql.job;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.GenerationArtifactReportEvidence;
import org.pangrova.persistence.generation.api.job.GenerationJobStore.GeneratedAnnModelCheck;
import org.pangrova.persistence.generation.api.job.GenerationJobStore.GeneratedAnnRead;
import org.pangrova.persistence.generation.api.job.GenerationJobStore.GeneratedAnnQuerySource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.query.api.session.JournalSessionPayload;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.pangrova.generation.api.constants.GenerationOutputTypeIds.GENERATED_COLUMN_VALUES;
import static org.pangrova.persistence.generation.api.job.GenerationJobStore.GENERATED_ANN_SOURCE_WINDOW;

/** Replays only original authorized pages and uses both existing physical owners on the query transaction. */
final class PostgresGeneratedAnnQueryRead {
    private PostgresGeneratedAnnQueryRead() {}

    static GeneratedAnnRead retain(Connection connection, GenerationTransactionAuthority authority,
            ExecutionTransactionFence queryFence, GenerationManifest index, ExecutionAnchor query,
            String principal, Map<String, GeneratedAnnQuerySource> sources,
            GeneratedAnnModelCheck modelCheck) throws SQLException {
        if (sources.isEmpty() || sources.size() > GENERATED_ANN_SOURCE_WINDOW) {
            throw new IllegalArgumentException("Generated ANN read has no bounded exact source window");
        }
        var contract = index.dependencySet().nativeGeneratedVectorIdentity(index.sourceId(), index.sourceSnapshot())
                .orElseThrow(() -> new IllegalStateException("Generated ANN read lacks its exact composite identity"));
        var expected = contract.publication();
        if (queryFence == null) {
            throw new IllegalStateException("Generated ANN requires the original query fence");
        }
        var originalIndex = authority.requireCurrent(connection, index.tenantId(), index.jobId());
        requireQuery(connection, queryFence, query, index.tenantId(), principal);
        var current = PostgresGenerationPublishedInputs.findManifest(connection, index.tenantId(),
                index.artifactId(), index.generation(), index.sourceSnapshot(), true).orElseThrow();
        if (!index.equals(current)) {
            throw new IllegalStateException("Generated ANN index manifest changed before its read");
        }
        var input = PostgresGenerationPublishedInputs.findManifest(connection, index.tenantId(), expected.artifactId(),
                expected.generation(), index.sourceSnapshot(), true).orElseThrow();
        if (!GENERATED_COLUMN_VALUES.equals(input.artifactType())
                || !Sha256Digests.equalSha256(
                        expected.manifestSha256(), input.manifestSha256())
                || !input.sourceId().equals(index.sourceId())) {
            throw new IllegalStateException("Generated ANN original input manifest no longer matches");
        }
        var originalInput = authority.requireCurrent(connection, index.tenantId(), input.jobId());
        PostgresGenerationPublishedInputs.requireGeneratedAnnProducer(input, originalInput, originalIndex, expected);
        if (!expected.targetColumn().equals(GeneratedValueSnapshotPinLedger.originalPublishedTarget(connection, input))
                || input.dependencySet().nativeSourceIdentity(input.sourceId(), input.sourceSnapshot())
                        .filter(contract.source()::equals).isEmpty()) {
            throw new IllegalStateException("Generated ANN input has a different published target or source owner");
        }
        var sourceScope = originalInput.authorizationScope();
        var table = sourceScope.definitionSnapshot().orElseThrow().declaration().table();
        var raw = org.pangrova.security.api.authorization.DeferredAuthorizationScope.raw(
                table, Set.of(expected.targetColumn()), table).permissions().get(0);
        authority.requireGeneratedAnnReader(connection, index.tenantId(), principal, sourceScope, raw);
        requireQuery(connection, queryFence, query, index.tenantId(), principal);
        var hold = GeneratedValueSnapshotPinLedger.findForJob(connection, index.tenantId(), input.jobId())
                .orElseThrow(() -> new IllegalStateException("Generated ANN input lost its original pin"));
        String deployment = hold.reservation().source().catalogDeploymentSha256();
        modelCheck.require(index, originalIndex, originalInput, deployment);
        var keys = sources.keySet().stream().sorted().toList();
        requireExactSplits(connection, index, input, sources, keys, deployment);
        var outputs = PostgresGenerationOutputQueries.loadLockedPublishedOutputs(
                connection, index.tenantId(), index.jobId(), keys);
        requireReports(connection, index, originalIndex, sources.keySet(), outputs);
        PostgresSnapshotPinLedger.retainForExecution(connection, index.tenantId(), index.artifactId(),
                index.generation(), index.sourceSnapshot(), query.executionId());
        GeneratedValueSnapshotPinLedger.retainForExecution(connection, index.tenantId(), input.jobId(),
                input.artifactId(), input.generation(), input.sourceId(), input.sourceSnapshot(), deployment,
                contract.source(), query.executionId());
        requireQuery(connection, queryFence, query, index.tenantId(), principal);
        modelCheck.require(index, originalIndex, originalInput, deployment);
        return new GeneratedAnnRead(index, query, sources, outputs);
    }

    private static void requireExactSplits(Connection connection, GenerationManifest index, GenerationManifest input,
            Map<String, GeneratedAnnQuerySource> selected, List<String> keys, String deployment) throws SQLException {
        var indexSplits = PostgresGenerationOutputQueries.loadPublishedSourceSplits(
                connection, index.tenantId(), index.jobId(), keys);
        var inputSplits = PostgresGenerationOutputQueries.loadPublishedSourceSplits(
                connection, input.tenantId(), input.jobId(), keys);
        for (var key : keys) {
            if (!indexSplits.containsKey(key) || !inputSplits.containsKey(key)) {
                throw new IllegalStateException("Generated ANN selected source is absent from an original cohort");
            }
            var requested = selected.get(key);
            org.pangrova.generation.codec.format.GeneratedAnnReportEvidence.requireQuerySplit(
                    indexSplits.get(key).canonicalSplitBytes(), inputSplits.get(key).canonicalSplitBytes(),
                    deployment, requested.catalogDeploymentSha256(), requested.splitId());
        }
    }

    private static void requireQuery(Connection connection, ExecutionTransactionFence queryFence,
            ExecutionAnchor query, String tenant, String principal) throws SQLException {
        queryFence.requireCurrent(connection, query.executionId(), query.ownerId(),
                query.ownerIncarnation(), query.fencingToken());
        // The original query admission row binds the tenant and authenticated principal to this exact anchor.
        try (var statement = connection.prepareStatement("""
                SELECT j.session_json FROM query_state_journal j
                WHERE j.query_id=? AND j.state='QUEUED' AND j.principal=? AND j.acceptance_receipt_json IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM query_state_journal terminal WHERE terminal.query_id=j.query_id
                    AND terminal.state IN ('FINISHED','FAILED','CANCELLED'))
                """)) {
            statement.setString(1, query.executionId());
            statement.setString(2, principal);
            try (var row = statement.executeQuery()) {
                if (!row.next() || !JournalSessionPayload.matchesAdmittedSubject(
                        query.executionId(), tenant, principal, row.getString(1)) || row.next()) {
                    throw new IllegalStateException("Generated ANN requires the original live admitted query subject");
                }
            }
        }
    }

    private static void requireReports(Connection connection, GenerationManifest index, GenerationDispatchSpec dispatch,
            Set<String> sources, List<GenerationOutput> outputs) throws SQLException {
        var loaded = new HashSet<String>();
        try (var statement = connection.prepareStatement("""
                SELECT s.source_object_id,p.page_id,p.stage_id,p.partition_id,p.attempt_id,
                  CASE WHEN octet_length(p.report_bytes)<=? THEN p.report_bytes END,p.report_sha256,
                  p.fencing_token,p.owner_epoch,p.execution_owner_id,p.execution_owner_incarnation,
                  p.execution_owner_token
                FROM artifact_build_page_sources s JOIN artifact_build_pages p
                  ON p.tenant_id=s.tenant_id AND p.job_id=s.job_id AND p.page_id=s.page_id
                WHERE s.tenant_id=? AND s.job_id=? AND p.state='SUCCEEDED' AND s.source_object_id=ANY (?)
                """)) {
            statement.setInt(1, GenerationArtifactReportEvidence.MAX_REPORT_BYTES);
            statement.setString(2, index.tenantId());
            statement.setString(3, index.jobId());
            statement.setArray(4, connection.createArrayOf("text", sources.toArray(String[]::new)));
            try (var row = statement.executeQuery()) {
                while (row.next()) {
                    var source = row.getString(1);
                    if (!loaded.add(source)) {
                        throw new IllegalStateException("Generated ANN source page is ambiguous");
                    }
                    var identity = new GenerationArtifactReportEvidence.Identity(
                            new GenerationJobKey(index.tenantId(), index.jobId()).executionId(), row.getString(2),
                            index.generation(), index.sourceId(), index.sourceSnapshot(),
                            row.getLong(8), row.getLong(9),
                            new GenerationExecutionOwner(row.getString("execution_owner_id"),
                                    row.getString("execution_owner_incarnation"),
                                    row.getLong("execution_owner_token")));
                    var known = GenerationArtifactReportEvidence.verifyStoredIndexOutput(
                            row.getBytes(6), row.getString(7), identity, index.artifactId(), index.artifactType(),
                            dispatch.stageGraph().requireStage(row.getInt(3)).bindingSetBytes());
                    known.requirePageCoordinates(row.getInt(3), row.getInt(4), row.getInt(5));
                    known.requireOutputProjection(outputs.stream().filter(
                            output -> source.equals(output.sourceObjectId())).toList());
                }
            }
        }
        if (!loaded.equals(sources)) {
            throw new IllegalStateException("Generated ANN source window has no complete actual Native proof");
        }
    }
}
