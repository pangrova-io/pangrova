package org.pangrova.persistence.generation.postgresql.job;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.persistence.generation.postgresql.query.PostgresGenerationQueries;

import org.pangrova.generation.api.exception.GenerationExecutionOwnerLostException;

import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.jdbc.api.generation.GenerationExecutionTransactionFence;

import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;
import org.pangrova.generation.codec.format.GenerationArtifactReportEvidence;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.page.GenerationPageCompletion;

import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.HexFormat;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Applies one fenced artifact page completion inside its caller's transaction. */
final class PostgresGenerationCompletion {
    private static final PostgresGenerationQueries INPUTS = new PostgresGenerationQueries();

    private PostgresGenerationCompletion() {}

    static boolean complete(GenerationTransactionAuthority transactionAuthority,
            GenerationExecutionTransactionFence executionFence,
            Connection connection, GenerationPageCompletion completion)
            throws SQLException {
        transactionAuthority.requireCurrent(connection, completion.tenantId(), completion.jobId());
        if (!ownsExecution(executionFence, connection, completion)) return false;
        GenerationJob job = PostgresGenerationJobStoreMappings.findJob(
                connection, completion.tenantId(), completion.jobId(), true).orElse(null);
        if (job == null) {
            return false;
        }
        PostgresGenerationJobStoreMappings.PageRow page = PostgresGenerationPageSelection.findPage(
                connection, completion.tenantId(), completion.jobId(),
                completion.pageId(), true).orElse(null);
        if (page == null) {
            return false;
        }
        // The execution anchor may expire while acquiring either job or page lock.
        if (!ownsExecution(executionFence, connection, completion)) return false;
        return applyCompletion(executionFence, connection, completion, job, page);
    }

    /** Producer authorization and the exact job and page locks are held by the caller's transaction. */
    static boolean completeLockedProducer(GenerationExecutionTransactionFence executionFence, Connection connection,
            GenerationPageCompletion completion, GenerationJob job,
            PostgresGenerationJobStoreMappings.PageRow page) throws SQLException {
        // Recheck the execution deadline after the potentially blocking job, page and exchange locks.
        if (!ownsExecution(executionFence, connection, completion)) return false;
        return applyCompletion(executionFence, connection, completion, job, page);
    }

    private static boolean ownsExecution(GenerationExecutionTransactionFence executionFence,
            Connection connection, GenerationPageCompletion completion) throws SQLException {
        try {
            executionFence.requireCurrent(connection, completion.tenantId(),
                    completion.jobId(), completion.executionOwner());
            return true;
        } catch (GenerationExecutionOwnerLostException staleOwner) {
            return false;
        }
    }

    private static boolean applyCompletion(GenerationExecutionTransactionFence executionFence,
            Connection connection, GenerationPageCompletion completion, GenerationJob job,
            PostgresGenerationJobStoreMappings.PageRow page) throws SQLException {
        if (!completion.executionOwner().equals(page.executionOwner())) {
            return false;
        }
        if ("SUCCEEDED".equals(page.state())) {
            boolean same = sameReport(page, completion);
            if (same && isNonTabularArtifact(page.kind())) {
                verifyOriginalReport(connection, job, page, completion);
            }
            return same;
        }
        if (!hasLiveFence(page, completion) || !hasLivePageLease(connection, page)) {
            return false;
        }
        validateAndInsertOutputs(connection, job, page, completion);
        // Custody locks and output insertion may block. Throw on lost ownership rather
        // than returning false, so the caller rolls back every inserted output.
        requireLiveCompletion(executionFence, connection, completion, page);
        markSucceeded(connection, completion);
        PostgresGenerationJobStoreTransitions.advanceCompletionBarrier(connection, job, completion.completedAt());
        requireLiveCompletion(executionFence, connection, completion, page);
        return true;
    }

    private static void requireLiveCompletion(GenerationExecutionTransactionFence executionFence,
            Connection connection, GenerationPageCompletion completion,
            PostgresGenerationJobStoreMappings.PageRow page) throws SQLException {
        executionFence.requireCurrent(connection, completion.tenantId(),
                completion.jobId(), completion.executionOwner());
        if (!hasLivePageLease(connection, page)) {
            throw new IllegalStateException("artifact completion page lease expired");
        }
    }

    private static boolean hasLivePageLease(Connection connection,
            PostgresGenerationJobStoreMappings.PageRow page) throws SQLException {
        // Database wall time sampled AFTER obtaining the actual row or custody lock:
        // transaction timestamps and the ingress report time cannot prove live ownership.
        try (var statement = connection.prepareStatement("SELECT clock_timestamp()");
             var row = statement.executeQuery()) {
            if (!row.next()) throw new SQLException("artifact completion database clock returned no row");
            return page.leaseExpiresAt().isAfter(row.getTimestamp(1).toInstant());
        }
    }

    private static boolean sameReport(
            PostgresGenerationJobStoreMappings.PageRow page,
            GenerationPageCompletion completion) {
        return Sha256Digests.isSha256Hex(page.reportSha256())
                && MessageDigest.isEqual(HexFormat.of().parseHex(completion.reportSha256()),
                        HexFormat.of().parseHex(page.reportSha256()))
                && MessageDigest.isEqual(completion.reportBytes(), page.reportBytes());
    }

    private static boolean hasLiveFence(
            PostgresGenerationJobStoreMappings.PageRow page,
            GenerationPageCompletion completion) {
        return "LEASED".equals(page.state())
                && page.fencingToken() == completion.fencingToken()
                && page.ownerEpoch() == completion.ownerEpoch()
                && page.leaseExpiresAt() != null
                && !page.leaseExpiresAt().isBefore(completion.completedAt());
    }

    private static void validateAndInsertOutputs(
            Connection connection, GenerationJob job,
            PostgresGenerationJobStoreMappings.PageRow page,
            GenerationPageCompletion completion) throws SQLException {
        List<String> expectedSources = page.kind() == GenerationPageKind.RELATIONAL_COMPUTE ? List.of()
                : INPUTS.loadSplits(connection, completion.tenantId(), completion.jobId(), completion.pageId())
                        .stream().map(GenerationSplit::dataObjectId).toList();
        var cohort = orderedCohort(connection, job, page, completion.outputs());
        List<GenerationOutput> admitted;
        if (cohort.isPresent()) {
            var report = reportIdentity(job, page, completion);
            admitted = cohort.orElseThrow().admitReportEvidence(completion.reportBytes(), completion.reportSha256(),
                    report, completion.outputs());
            PostgresGenerationMultipartJournal.requireVerifiedOutputs(connection, page, admitted, cohort.orElseThrow());
            requireManifestBudget(connection, job, completion.outputs().size());
        } else {
            PostgresGenerationJobStoreTransitions.validateOutputCoverage(
                    job, page, expectedSources, completion.outputs());
            // Versioned generated pairs have their own original frozen writer verifier below.
            // The verifier still rejects self-reported provider authority on a local/legacy generated job.
            boolean generatedSource = page.kind() == GenerationPageKind.SOURCE_MAP
                    && GenerationArtifactReportEvidence.requiresOriginalGeneratedOutput(job.artifactType());
            if (!GenerationArtifactReportEvidence.requiresVersionedIndexOutput(job.artifactType()) && !generatedSource
                    && completion.outputs().stream().anyMatch(output -> output.exactRevision().isPresent())) {
                throw new IllegalArgumentException("Artifact revision requires an authorized durable write cohort");
            }
            if (isNonTabularArtifact(page.kind())) {
                verifyOriginalReport(connection, job, page, completion);
            }
            admitted = completion.outputs();
        }
        var packs = admitted.stream().flatMap(output -> output.exactRevision()
                .map(revision -> new PackRegistration(
                        revision.provider().name(), revision.objectKey(), revision.versionId()))
                .or(() -> PackRegistration.fromUri(output.opaqueUri(), output.s3VersionId(),
                        uri -> StorageObjectScope.canonical("s3", uri))).stream()).toList();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(connection, packs);
        for (GenerationOutput output : admitted) {
            PostgresGenerationJobStoreTransitions.insertOutput(
                    connection, completion.tenantId(),
                    completion.jobId(), completion.pageId(), output);
        }
    }

    private static boolean isNonTabularArtifact(GenerationPageKind kind) {
        return kind == GenerationPageKind.SOURCE_MAP || kind == GenerationPageKind.DEPENDENCY_REDUCE
                || kind == GenerationPageKind.GENERATION_FINALIZE;
    }

    private static GenerationArtifactReportEvidence.Identity reportIdentity(GenerationJob job,
            PostgresGenerationJobStoreMappings.PageRow page, GenerationPageCompletion completion) {
        return new GenerationArtifactReportEvidence.Identity(
                new GenerationJobKey(job.tenantId(), job.jobId()).executionId(), page.pageId(),
                job.stagingGeneration(), job.sourceId(), job.sourceSnapshot(), completion.fencingToken(),
                completion.ownerEpoch(), completion.executionOwner());
    }

    private static void verifyOriginalReport(Connection connection, GenerationJob job,
            PostgresGenerationJobStoreMappings.PageRow page, GenerationPageCompletion completion) throws SQLException {
        var identity = reportIdentity(job, page, completion);
        GenerationArtifactReportEvidence.VerifiedReport evidence;
        if (GenerationArtifactReportEvidence.requiresVersionedIndexOutput(job.artifactType())) {
            var dispatch = INPUTS.findStoredDispatch(connection, job.tenantId(), job.jobId()).orElseThrow(() ->
                    new IllegalStateException("Native index completion requires its original frozen dispatch"))
                    .dispatchSpec();
            evidence = GenerationArtifactReportEvidence.verifyStoredIndexOutput(
                    completion.reportBytes(), completion.reportSha256(), identity, job.artifactId(), job.artifactType(),
                    dispatch.stageGraph().requireStage(page.stageId()).bindingSetBytes());
        } else if (GenerationArtifactReportEvidence.requiresOriginalGeneratedOutput(job.artifactType())) {
            var dispatch = INPUTS.findStoredDispatch(connection, job.tenantId(), job.jobId()).orElseThrow(() ->
                    new IllegalStateException("Generated completion requires its original frozen dispatch"))
                    .dispatchSpec();
            evidence = GenerationArtifactReportEvidence.verifyStoredGeneratedOutput(
                    completion.reportBytes(), completion.reportSha256(), identity, job.artifactId(), job.artifactType(),
                    dispatch.stageGraph().requireStage(page.stageId()).bindingSetBytes());
        } else {
            evidence = GenerationArtifactReportEvidence.verify(
                    completion.reportBytes(), completion.reportSha256(), identity);
        }
        evidence.requirePageCoordinates(page.stageId(), page.partitionId(), page.attemptId());
        evidence.requireOutputProjection(completion.outputs());
    }

    private static java.util.Optional<TabularOutputCohortContract> orderedCohort(
            Connection connection, GenerationJob job, PostgresGenerationJobStoreMappings.PageRow page,
            List<GenerationOutput> outputs) throws SQLException {
        if (page.kind() != GenerationPageKind.RELATIONAL_PARTITION
                || !TabularOutputCohortContract
                        .isTrainingArtifact(job.artifactId())) {
            return java.util.Optional.empty();
        }
        var dispatch = INPUTS.findStoredDispatch(connection, job.tenantId(), job.jobId()).orElseThrow().dispatchSpec();
        var cohort = TabularOutputCohortContract.fromFrozenStage(
                dispatch.stageGraph().requireStage(page.stageId()), job.artifactId(), job.stagingGeneration(),
                job.sourceId(), job.sourceSnapshot());
        cohort.ifPresent(contract -> {
            contract.requireJob(job);
            contract.requireWriteBudget(outputs, dispatch.maxSpillBytes());
        });
        return cohort;
    }

    private static void requireManifestBudget(Connection connection, GenerationJob job, int incoming)
            throws SQLException {
        // The exact generation job row is already locked by applyCompletion.
        // Avoid a count scan when the maximum possible prior cohort still fits.
        long upperBound = Math.addExact(Math.multiplyExact((long) job.completedPages(),
                TabularOutputCohortContract.MAX_CHUNKS_PER_PAGE), incoming);
        if (upperBound <= TabularOutputCohortContract.MAX_MANIFEST_OBJECTS) {
            return;
        }
        // Count before any insert so concurrent pages cannot cross the bound.
        try (var statement = connection.prepareStatement(
                "SELECT COUNT(*) FROM artifact_build_outputs WHERE tenant_id=? AND job_id=?")) {
            statement.setString(1, job.tenantId());
            statement.setString(2, job.jobId());
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || Math.addExact(rows.getLong(1), incoming)
                        > TabularOutputCohortContract.MAX_MANIFEST_OBJECTS) {
                    throw new IllegalArgumentException("Training Dataset exceeds its bounded manifest object cohort");
                }
            }
        }
    }

    private static void markSucceeded(
            Connection connection, GenerationPageCompletion completion) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE artifact_build_pages SET state='SUCCEEDED', report_bytes=?, "
                        + "report_sha256=?, lease_owner=NULL, lease_expires_at=NULL, "
                        + "failure_reason=NULL, updated_at=? WHERE job_id=? AND page_id=? "
                        + "AND tenant_id=? AND state='LEASED' "
                        + "AND fencing_token=? AND owner_epoch=?")) {
            statement.setBytes(1, completion.reportBytes());
            statement.setString(2, completion.reportSha256()
                    .toLowerCase(java.util.Locale.ROOT));
            setInstant(statement, 3, completion.completedAt());
            statement.setString(4, completion.jobId());
            statement.setString(5, completion.pageId());
            statement.setString(6, completion.tenantId());
            statement.setLong(7, completion.fencingToken());
            statement.setLong(8, completion.ownerEpoch());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("artifact completion fence was lost");
            }
        }
    }
}
