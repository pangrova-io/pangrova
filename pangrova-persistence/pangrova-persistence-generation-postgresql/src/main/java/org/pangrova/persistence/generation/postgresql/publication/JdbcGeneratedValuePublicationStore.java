package org.pangrova.persistence.generation.postgresql.publication;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.codec.format.GenerationRevisionDigest;

import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.jdbc.api.generation.GenerationExecutionTransactionFence;

import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionInputs;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.codec.format.BuiltInGenerationOutputFormats;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.persistence.generation.api.publication.GenerationPublicationStore;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildDescriptor;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildMetadataStore;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueGenerationReference;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static org.pangrova.common.validation.Preconditions.requireText;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.canonicalInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/**
 * Atomic publication and snapshot lookup for generated-column value sidecars.
 *
 * <p>This adapter deliberately does not use index descriptors. It validates
 * the generic artifact work-page contract, inserts an immutable generation,
 * updates the generated-column active pointer, and publishes the generic job
 * under one database transaction and fencing token.</p>
 */
public final class JdbcGeneratedValuePublicationStore
        implements GenerationPublicationStore, GeneratedValueBuildMetadataStore {

    private final DataSource dataSource;
    private final GenerationTransactionAuthority transactionAuthority;
    private final GenerationExecutionTransactionFence executionFence;
    private final GenerationTransactionInputs inputs;
    private final JdbcGeneratedValueDescriptorStore descriptorStore;

    /** Composes descriptor publication with current authority and the same-transaction execution fence. */
    public JdbcGeneratedValuePublicationStore(
            DataSource dataSource, GenerationTransactionAuthority transactionAuthority,
            GenerationExecutionTransactionFence executionFence, GenerationTransactionInputs inputs) {
        this.transactionAuthority = java.util.Objects.requireNonNull(transactionAuthority, "transactionAuthority");
        this.executionFence = java.util.Objects.requireNonNull(executionFence, "executionFence");
        this.inputs = Objects.requireNonNull(inputs, "inputs");
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.descriptorStore = new JdbcGeneratedValueDescriptorStore(dataSource);
    }

    @Override
    public void register(GeneratedValueBuildDescriptor descriptor) {
        descriptorStore.register(descriptor);
    }

    @Override
    public Optional<GeneratedValueGenerationReference> findGeneration(
            String tenantId, String sourceId, String targetColumn, String sourceSnapshot) {
        requireText(tenantId, "tenantId");
        requireText(sourceId, "sourceId");
        requireText(targetColumn, "targetColumn");
        requireText(sourceSnapshot, "sourceSnapshot");
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT tenant_id,artifact_id,generation,source_id,source_snapshot,target_column "
                             + "FROM generated_value_generation_manifests "
                             + "WHERE tenant_id=? AND source_id=? "
                             + "AND LOWER(target_column)=LOWER(?) "
                             + "AND source_snapshot=? ORDER BY publication_epoch DESC")) {
            statement.setString(1, tenantId);
            statement.setString(2, sourceId);
            statement.setString(3, targetColumn);
            statement.setString(4, sourceSnapshot);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                return Optional.of(new GeneratedValueGenerationReference(
                        result.getString(1), result.getString(2), result.getString(3),
                        result.getString(4), result.getString(5), result.getString(6)));
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Find generated-value artifact failed", failure);
        }
    }

    @Override
    public Optional<GeneratedValueGenerationReference> findGenerationForDeclaration(
            String tenantId, String sourceId, String targetColumn, String sourceSnapshot,
            Declaration declaration) {
        requireText(tenantId, "tenantId");
        requireText(sourceId, "sourceId");
        requireText(targetColumn, "targetColumn");
        requireText(sourceSnapshot, "sourceSnapshot");
        Objects.requireNonNull(declaration, "declaration");
        // Bound the original unique job/dispatch lookups before decoding any declaration bytes.
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     WITH scoped AS (
                         SELECT tenant_id,artifact_id,generation,source_id,source_snapshot,target_column,
                             state,publication_epoch
                         FROM generated_value_generation_manifests
                         WHERE tenant_id=? AND source_id=? AND LOWER(target_column)=LOWER(?) AND source_snapshot=?
                     ), qualified AS (
                         SELECT m.tenant_id,m.artifact_id,m.generation,m.source_id,m.source_snapshot,m.target_column
                         FROM scoped m
                         JOIN LATERAL (
                             SELECT j.job_id
                             FROM artifact_build_jobs j
                             WHERE (j.tenant_id,j.artifact_id,j.staging_generation) =
                                 (m.tenant_id,m.artifact_id,m.generation)
                                 AND (j.source_id,j.source_snapshot)=(m.source_id,m.source_snapshot)
                                 AND j.artifact_type='GENERATED_COLUMN_VALUES' AND j.state='PUBLISHED'
                             LIMIT 1
                         ) j ON TRUE
                         JOIN LATERAL (
                             SELECT s.authorization_scope_bytes
                             FROM artifact_build_dispatch_specs s
                             WHERE (s.tenant_id,s.job_id)=(m.tenant_id,j.job_id)
                             LIMIT 1
                         ) s ON TRUE
                         WHERE (convert_from(s.authorization_scope_bytes,'UTF8')::jsonb -> 'definition')
                             @> jsonb_build_object('catalog',CAST(? AS text),'schema',CAST(? AS text),
                                 'table',CAST(? AS text),'schemaSha256',CAST(? AS text),
                                 'generatedColumnsSha256',CAST(? AS text),'hasGeneratedColumns',true)
                         ORDER BY (m.state='ACTIVE') DESC,m.publication_epoch DESC
                         LIMIT 1
                     )
                     SELECT q.*,EXISTS (SELECT 1 FROM scoped) AS published
                     FROM (VALUES (1)) observed(probe) LEFT JOIN qualified q ON TRUE
                     """)) {
            statement.setString(1, tenantId);
            statement.setString(2, sourceId);
            statement.setString(3, targetColumn);
            statement.setString(4, sourceSnapshot);
            statement.setString(5, declaration.catalog());
            statement.setString(6, declaration.schema());
            statement.setString(7, declaration.table());
            statement.setString(8, declaration.schemaSha256());
            statement.setString(9, declaration.generatedColumnsSha256());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException("Generated declaration lookup returned no evidence");
                }
                if (result.getString(1) == null) {
                    if (result.getBoolean("published")) {
                        throw new IllegalStateException(
                                "Generated query definition differs from the exact published declaration");
                    }
                    return Optional.empty();
                }
                return Optional.of(new GeneratedValueGenerationReference(
                        result.getString(1), result.getString(2), result.getString(3),
                        result.getString(4), result.getString(5), result.getString(6)));
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Find declared generated-value artifact failed", failure);
        }
    }

    @Override
    public GenerationManifest publishClaimed(
            GenerationJob claimedJob, String owner, long ownerEpoch, Instant now) {
        Objects.requireNonNull(claimedJob, "claimedJob must not be null");
        requireText(owner, "owner");
        Objects.requireNonNull(now, "now must not be null");
        if (!GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(claimedJob.artifactType())) {
            throw new IllegalArgumentException(
                    "generated-value publisher cannot publish " + claimedJob.artifactType());
        }
        if (ownerEpoch <= 0 || claimedJob.publicationFencingToken() <= 0) {
            throw new IllegalArgumentException("publication owner epoch and fence must be positive");
        }
        BuiltInGenerationOutputFormats.require(claimedJob.formatId(), claimedJob.artifactType());
        GenerationManifest commitCandidate = null;
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                var dispatch = transactionAuthority.requireCurrent(
                        connection, claimedJob.tenantId(), claimedJob.jobId());
                executionFence.requirePublication(connection, claimedJob.tenantId(), claimedJob.jobId());
                GenerationManifest manifest = publishLocked(
                        connection, claimedJob, owner, ownerEpoch, now, dispatch.stageGraph());
                // Recheck after every potentially blocking publication write, before commit.
                // Expiry here rolls back the generation, descriptor pointer and job together.
                executionFence.requirePublication(connection, claimedJob.tenantId(), claimedJob.jobId());
                commitCandidate = manifest;
                connection.commit();
                return manifest;
            } catch (SQLException | RuntimeException failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            // Earlier errors have no completed original mutation to confirm. A lost commit
            // reply must never cause publication to be run again on a replacement connection.
            if (commitCandidate != null) {
                try {
                    if (confirmCommittedPublication(claimedJob, owner, ownerEpoch, commitCandidate)) {
                        return commitCandidate;
                    }
                } catch (SQLException | RuntimeException observation) {
                    if (observation != failure) failure.addSuppressed(observation);
                }
            }
            throw new MetastoreException("Atomic generated-value publication failed", failure);
        }
    }

    private boolean confirmCommittedPublication(GenerationJob claim, String owner, long ownerEpoch,
            GenerationManifest original) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("""
                     SELECT 1
                     FROM artifact_build_jobs j
                     JOIN generated_value_generation_manifests m
                         ON (m.tenant_id,m.artifact_id,m.generation)=(j.tenant_id,j.artifact_id,j.staging_generation)
                         AND (m.source_id,m.source_snapshot)=(j.source_id,j.source_snapshot)
                     WHERE (j.tenant_id,j.job_id,j.artifact_id,j.artifact_type,j.staging_generation,
                            j.source_id,j.source_snapshot)=(?,?,?,?,?,?,?)
                         AND j.state='PUBLISHED'
                         AND (j.publication_owner,j.publication_owner_epoch,j.publication_fencing_token)=(?,?,?)
                         AND j.publication_expected_updated_at=?
                         AND (j.manifest_sha256,j.published_object_count,j.published_row_count,j.published_total_bytes,
                              j.published_at)=(?,?,?,?,?)
                         AND (m.manifest_sha256,m.object_count,m.row_count,m.total_bytes,m.published_at)=
                             (j.manifest_sha256,j.published_object_count,j.published_row_count,j.published_total_bytes,
                              j.published_at)
                     """)) {
            int parameter = 1;
            statement.setString(parameter++, original.tenantId());
            statement.setString(parameter++, original.jobId());
            statement.setString(parameter++, original.artifactId());
            statement.setString(parameter++, original.artifactType());
            statement.setString(parameter++, original.generation());
            statement.setString(parameter++, original.sourceId());
            statement.setString(parameter++, original.sourceSnapshot());
            statement.setString(parameter++, owner);
            statement.setLong(parameter++, ownerEpoch);
            statement.setLong(parameter++, claim.publicationFencingToken());
            setInstant(statement, parameter++, claim.publicationExpectedUpdatedAt());
            statement.setString(parameter++, original.manifestSha256());
            statement.setLong(parameter++, original.objectCount());
            statement.setLong(parameter++, original.rowCount());
            statement.setLong(parameter++, original.totalBytes());
            setInstant(statement, parameter, original.publishedAt());
            try (ResultSet observed = statement.executeQuery()) {
                return observed.next();
            }
        }
    }

    private GenerationManifest publishLocked(
            Connection connection, GenerationJob claimedJob,
            String owner, long ownerEpoch, Instant now, GenerationStageGraph graph) throws SQLException {
        JobRow job = lockClaimedJob(connection, claimedJob, owner, ownerEpoch, now);
        List<GenerationOutput> outputs =
                GenerationPublicationOutputValidator.loadAndValidate(connection, job, graph);
        Aggregate aggregate = aggregate(job, outputs);
        JdbcGeneratedValueDescriptorStore.GeneratedDescriptor descriptor =
                JdbcGeneratedValueDescriptorStore.lock(
                        connection, job.tenantId(), job.artifactId());
        if (descriptor == null || !descriptor.sourceId().equals(job.sourceId())) {
            throw new IllegalStateException(
                    "Generated-value descriptor is absent or differs from the build");
        }
        long publicationEpoch = Math.addExact(descriptor.publicationEpoch(), 1L);
        boolean activate = JdbcGeneratedValueDescriptorStore.shouldActivate(descriptor, job);
        GenerationManifest manifest = manifest(job, aggregate, now);
        if (activate) {
            retireActiveGeneration(connection, job.tenantId(), job.artifactId());
        }
        insertGeneration(connection, descriptor.targetColumn(), manifest,
                publicationEpoch, activate ? "ACTIVE" : "RETIRED");
        if (activate) {
            JdbcGeneratedValueDescriptorStore.activate(
                    connection, descriptor, job, publicationEpoch, now);
        } else {
            JdbcGeneratedValueDescriptorStore.advanceEpoch(
                    connection, descriptor, publicationEpoch, now);
        }
        publishArtifactJob(connection, job, aggregate, owner, ownerEpoch, now);
        return manifest;
    }

    private JobRow lockClaimedJob(
            Connection connection, GenerationJob claimed,
            String owner, long ownerEpoch, Instant now) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT * FROM artifact_build_jobs "
                        + "WHERE tenant_id=? AND job_id=? FOR UPDATE")) {
            statement.setString(1, claimed.tenantId());
            statement.setString(2, claimed.jobId());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException("Artifact job disappeared before publication");
                }
                Instant expiresAt = getInstant(result, "publication_lease_expires_at");
                if (!GenerationJobState.READY_TO_PUBLISH.name().equals(result.getString("state"))
                        || !owner.equals(result.getString("publication_owner"))
                        || ownerEpoch != result.getLong("publication_owner_epoch")
                        || claimed.publicationFencingToken()
                        != result.getLong("publication_fencing_token")
                        || expiresAt == null || expiresAt.isBefore(now)) {
                    throw new IllegalStateException(
                            "Artifact publication lease is stale or mismatched");
                }
                JobRow row = mapJobRow(connection, result);
                requireStableIdentity(row, claimed);
                return row;
            }
        }
    }

    private JobRow mapJobRow(Connection connection, ResultSet result) throws SQLException {
        String jobId = result.getString("job_id");
        return new JobRow(
                result.getString("tenant_id"), jobId, result.getString("artifact_id"),
                result.getString("artifact_type"), result.getString("staging_generation"),
                result.getString("source_id"), result.getString("source_snapshot"),
                org.pangrova.generation.api.enums.GenerationExecutionKind.valueOf(
                        result.getString("execution_kind")),
                new org.pangrova.generation.api.dependency.GenerationDependencySet(
                        inputs.loadJobDependencies(
                                connection, result.getString("tenant_id"), jobId),
                        result.getString("dependency_set_sha256")),
                org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy.valueOf(
                        result.getString("empty_partition_policy")),
                result.getString("format_id"), result.getInt("format_major"),
                result.getInt("format_minor"), result.getString("schema_sha256"),
                result.getString("writer_build_id"), result.getString("encryption_key_ref"),
                result.getInt("expected_pages"), result.getInt("completed_pages"),
                result.getLong("publication_fencing_token"),
                getInstant(result, "publication_expected_updated_at"));
    }

    private static void requireStableIdentity(JobRow row, GenerationJob claimed) {
        if (!matchesSourceIdentity(row, claimed)
                || row.executionKind() != claimed.executionKind()
                || !row.dependencySet().equals(claimed.dependencySet())
                || row.emptyPartitionPolicy() != claimed.emptyPartitionPolicy()
                || !row.formatId().equals(claimed.formatId())
                || row.formatMajor() != claimed.formatMajor()
                || row.formatMinor() != claimed.formatMinor()
                || !row.schemaSha256().equalsIgnoreCase(claimed.schemaSha256())
                || !row.writerBuildId().equals(claimed.writerBuildId())
                || !row.publicationExpectedUpdatedAt()
                .equals(claimed.publicationExpectedUpdatedAt())) {
            throw new IllegalStateException("Claimed artifact identity changed before publication");
        }
    }

    private static boolean matchesSourceIdentity(JobRow row, GenerationJob claimed) {
        return row.tenantId().equals(claimed.tenantId())
                && row.artifactId().equals(claimed.artifactId())
                && row.artifactType().equals(claimed.artifactType())
                && row.generation().equals(claimed.stagingGeneration())
                && row.sourceId().equals(claimed.sourceId())
                && row.sourceSnapshot().equals(claimed.sourceSnapshot());
    }

    private static Aggregate aggregate(
            GenerationPublicationJob job, List<GenerationOutput> outputs) {
        long bytes = outputs.stream().mapToLong(GenerationOutput::sizeBytes)
                .reduce(0L, Math::addExact);
        Map<String, Long> sourceRows = new HashMap<>();
        for (GenerationOutput output : outputs) {
            if (output.scope() != GenerationOutputScope.SOURCE_OBJECT) {
                continue;
            }
            Long previous = sourceRows.putIfAbsent(output.sourceObjectId(), output.rowCount());
            if (previous != null && previous.longValue() != output.rowCount()) {
                throw new IllegalStateException("Artifact objects disagree on source row count");
            }
        }
        long rows = sourceRows.values().stream().mapToLong(Long::longValue)
                .reduce(0L, Math::addExact);
        return new Aggregate(outputs.size(), rows, bytes, manifestDigest(job, outputs));
    }

    private static GenerationManifest manifest(
            JobRow job, Aggregate aggregate, Instant now) {
        return new GenerationManifest(
                job.tenantId(), job.jobId(), job.artifactId(),
                job.artifactType(), job.generation(),
                job.sourceId(), job.sourceSnapshot(), job.executionKind(),
                job.dependencySet(), job.emptyPartitionPolicy(), job.formatId(),
                job.formatMajor(), job.formatMinor(), job.schemaSha256(),
                job.writerBuildId(),
                "metadata://artifact-generation/" + aggregate.manifestSha256(),
                aggregate.manifestSha256(), aggregate.objectCount(), aggregate.rowCount(),
                aggregate.totalBytes(), canonicalInstant(now));
    }

    private static String manifestDigest(
            GenerationPublicationJob job, List<GenerationOutput> outputs) {
        MessageDigest digest = Sha256Digests.sha256();
        update(digest, job.tenantId());
        update(digest, job.artifactId());
        update(digest, job.artifactType());
        update(digest, job.generation());
        update(digest, job.sourceId());
        update(digest, job.sourceSnapshot());
        update(digest, job.executionKind().name());
        update(digest, job.dependencySet().sha256());
        update(digest, job.emptyPartitionPolicy().name());
        update(digest, job.formatId());
        update(digest, Integer.toString(job.formatMajor()));
        update(digest, Integer.toString(job.formatMinor()));
        update(digest, job.schemaSha256().toLowerCase(java.util.Locale.ROOT));
        update(digest, job.writerBuildId());
        outputs.stream().sorted(Comparator
                        .comparing(GenerationOutput::sourceObjectId)
                        .thenComparingInt(GenerationOutput::ordinal)
                        .thenComparing(GenerationOutput::objectId))
                .forEach(output -> {
                    update(digest, output.sourceObjectId());
                    update(digest, output.objectRole());
                    update(digest, output.objectId());
                    update(digest, output.opaqueUri());
                    update(digest, output.checksumSha256().toLowerCase(java.util.Locale.ROOT));
                    update(digest, Long.toString(output.sizeBytes()));
                    update(digest, Long.toString(output.rowCount()));
                    update(digest, Integer.toString(output.ordinal()));
                    update(digest, output.scope().name());
                    update(digest, output.encryptionKeyRef());
                });
        GenerationRevisionDigest.updateManifest(digest, outputs);
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void retireActiveGeneration(
            Connection connection, String tenantId, String artifactId)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE generated_value_generation_manifests SET state='RETIRED' "
                        + "WHERE tenant_id=? AND artifact_id=? AND state='ACTIVE'")) {
            statement.setString(1, tenantId);
            statement.setString(2, artifactId);
            statement.executeUpdate();
        }
    }

    private static void insertGeneration(
            Connection connection, String targetColumn,
            GenerationManifest manifest, long publicationEpoch, String state)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO generated_value_generation_manifests "
                        + "(tenant_id,artifact_id,generation,source_id,source_snapshot,"
                        + "target_column,format_id,"
                        + "format_major,format_minor,schema_sha256,writer_build_id,object_count,"
                        + "row_count,total_bytes,manifest_sha256,publication_epoch,state,published_at) "
                        + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
            int parameter = 1;
            statement.setString(parameter++, manifest.tenantId());
            statement.setString(parameter++, manifest.artifactId());
            statement.setString(parameter++, manifest.generation());
            statement.setString(parameter++, manifest.sourceId());
            statement.setString(parameter++, manifest.sourceSnapshot());
            statement.setString(parameter++, targetColumn);
            statement.setString(parameter++, manifest.formatId());
            statement.setInt(parameter++, manifest.formatMajor());
            statement.setInt(parameter++, manifest.formatMinor());
            statement.setString(parameter++, manifest.schemaSha256().toLowerCase(java.util.Locale.ROOT));
            statement.setString(parameter++, manifest.writerBuildId());
            statement.setLong(parameter++, manifest.objectCount());
            statement.setLong(parameter++, manifest.rowCount());
            statement.setLong(parameter++, manifest.totalBytes());
            statement.setString(parameter++, manifest.manifestSha256());
            statement.setLong(parameter++, publicationEpoch);
            statement.setString(parameter++, state);
            setInstant(statement, parameter, manifest.publishedAt());
            statement.executeUpdate();
        }
    }

    private static void publishArtifactJob(
            Connection connection, JobRow job, Aggregate aggregate,
            String owner, long ownerEpoch, Instant now) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE artifact_build_jobs SET state='PUBLISHED',manifest_sha256=?,"
                        + "published_object_count=?,published_row_count=?,published_total_bytes=?,"
                        + "published_at=?,publication_lease_expires_at=NULL,failure_reason=NULL,"
                        + "updated_at=? WHERE tenant_id=? AND job_id=? "
                        + "AND state='READY_TO_PUBLISH' "
                        + "AND publication_owner=? AND publication_owner_epoch=? "
                        + "AND publication_fencing_token=? AND publication_lease_expires_at>=?")) {
            int parameter = 1;
            statement.setString(parameter++, aggregate.manifestSha256());
            statement.setLong(parameter++, aggregate.objectCount());
            statement.setLong(parameter++, aggregate.rowCount());
            statement.setLong(parameter++, aggregate.totalBytes());
            setInstant(statement, parameter++, now);
            setInstant(statement, parameter++, now);
            statement.setString(parameter++, job.tenantId());
            statement.setString(parameter++, job.jobId());
            statement.setString(parameter++, owner);
            statement.setLong(parameter++, ownerEpoch);
            statement.setLong(parameter++, job.publicationFence());
            setInstant(statement, parameter, now);
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Artifact publication fence was lost");
            }
        }
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    private record JobRow(
            String tenantId,
            String jobId,
            String artifactId,
            String artifactType,
            String generation,
            String sourceId,
            String sourceSnapshot,
            org.pangrova.generation.api.enums.GenerationExecutionKind executionKind,
            org.pangrova.generation.api.dependency.GenerationDependencySet dependencySet,
            org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy emptyPartitionPolicy,
            String formatId,
            int formatMajor,
            int formatMinor,
            String schemaSha256,
            String writerBuildId,
            String encryptionKeyRef,
            int expectedPages,
            int completedPages,
            long publicationFence,
            Instant publicationExpectedUpdatedAt) implements GenerationPublicationJob {}

    private record Aggregate(
            long objectCount, long rowCount, long totalBytes, String manifestSha256) {}
}
