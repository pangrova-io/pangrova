package org.pangrova.persistence.generation.postgresql.job;

import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.jdbc.api.generation.GenerationJobSubmissionTransactions;
import org.pangrova.persistence.jdbc.api.generation.GenerationPublicationCandidates;
import org.pangrova.persistence.jdbc.api.generation.GenerationExecutionTransactionFence;
import org.pangrova.persistence.generation.postgresql.execution.PostgresGenerationExecutionRoutes;

import org.pangrova.persistence.generation.postgresql.execution.PostgresCurrentGenerationAuthority;
import org.pangrova.persistence.generation.postgresql.exchange.PostgresGenerationStageExchangeStore;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.generation.api.job.SnapshotPinIntent;
import org.pangrova.persistence.generation.api.job.SnapshotPinPressure;
import org.pangrova.persistence.generation.api.job.SnapshotPinReservation;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;
import static org.pangrova.persistence.generation.postgresql.job.PostgresGenerationPageSelection.findPage;
import static org.pangrova.persistence.generation.postgresql.job.PostgresGenerationPageSelection.selectClaimablePage;

/** PostgreSQL-backed implementation of the durable artifact-build state machine. */
@org.pangrova.common.api.annotation.Internal
public final class PostgresGenerationJobStore extends PostgresGenerationJobStoreTransitions
        implements GenerationJobStore, GenerationJobSubmissionTransactions {

    private final PostgresGenerationJobReader reader;

    private final GenerationTransactionAuthority transactionAuthority;
    private final GenerationExecutionTransactionFence executionFence;
    private final org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence queryFence;
    private final GenerationPublicationCandidates publicationCandidates;

    /** Uses explicitly assembled current authority and execution fencing on each store transaction. */
    public PostgresGenerationJobStore(
            DataSource dataSource, GenerationTransactionAuthority transactionAuthority,
            GenerationExecutionTransactionFence executionFence,
            GenerationPublicationCandidates publicationCandidates) {
        this(dataSource, transactionAuthority, executionFence, publicationCandidates, null);
    }

    /** Original query ownership is supplied by the production Query transaction fence. */
    public PostgresGenerationJobStore(DataSource dataSource, GenerationTransactionAuthority transactionAuthority,
            GenerationExecutionTransactionFence executionFence, GenerationPublicationCandidates publicationCandidates,
            org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence queryFence) {
        super(dataSource);
        this.queryFence = queryFence;
        this.transactionAuthority = java.util.Objects.requireNonNull(transactionAuthority, "transactionAuthority");
        this.executionFence = java.util.Objects.requireNonNull(executionFence, "executionFence");
        this.publicationCandidates = Objects.requireNonNull(publicationCandidates, "publicationCandidates");
        this.reader = new PostgresGenerationJobReader(dataSource);
    }

    @Override
    public void createJob(
            GenerationJob job, GenerationDispatchSpec dispatchSpec,
            List<GenerationPage> pages) {
        List<GenerationPage> immutablePages =
                PostgresGenerationAdmission.validateNewJob(job, dispatchSpec, pages);
        inTransaction("create artifact build job", connection -> {
            createJob(transactionAuthority, connection, job, dispatchSpec, immutablePages);
            return null;
        });
    }

    @Override
    public SnapshotPinIntent reserveSnapshotPin(SnapshotPinReservation reservation) {
        return inTransaction("reserve source snapshot pin", connection ->
                PostgresSnapshotPinLedger.reserve(connection, transactionAuthority, reservation));
    }

    @Override
    public boolean markSnapshotPinPinned(String tenantId, String pinOwner, Instant now) {
        requireText(tenantId, "tenantId");
        requireText(pinOwner, "pinOwner");
        Objects.requireNonNull(now, "now");
        return inTransaction("mark source snapshot pinned", connection ->
                PostgresSnapshotPinLedger.markPinned(connection, tenantId, pinOwner, now));
    }

    @Override
    public boolean beginSnapshotPinRelease(String tenantId, String pinOwner, Instant now) {
        requireText(tenantId, "tenantId");
        requireText(pinOwner, "pinOwner");
        Objects.requireNonNull(now, "now");
        return inTransaction("begin source snapshot release", connection ->
                PostgresSnapshotPinLedger.beginRelease(connection, tenantId, pinOwner, now));
    }

    @Override
    public Optional<SnapshotPinIntent> claimSnapshotPinCleanup(
            String tenantId, String pinOwner, Instant orphanGraceCutoff, Instant droppedGraceCutoff, Instant now) {
        requireText(tenantId, "tenantId");
        requireText(pinOwner, "pinOwner");
        Objects.requireNonNull(orphanGraceCutoff, "orphanGraceCutoff");
        Objects.requireNonNull(droppedGraceCutoff, "droppedGraceCutoff");
        Objects.requireNonNull(now, "now");
        return inTransaction("claim source snapshot pin cleanup", connection ->
                PostgresSnapshotPinLedger.claimCleanup(
                        connection, tenantId, pinOwner, orphanGraceCutoff, droppedGraceCutoff, now));
    }

    @Override
    public boolean markSnapshotPinReleased(String tenantId, String pinOwner, Instant now) {
        requireText(tenantId, "tenantId");
        requireText(pinOwner, "pinOwner");
        Objects.requireNonNull(now, "now");
        return inTransaction("mark source snapshot released", connection ->
                PostgresSnapshotPinLedger.markReleased(connection, tenantId, pinOwner, now));
    }

    @Override
    public Optional<SnapshotPinIntent> findSnapshotPin(String tenantId, String pinOwner) {
        requireText(tenantId, "tenantId");
        requireText(pinOwner, "pinOwner");
        return inTransaction("find source snapshot pin", connection ->
                PostgresSnapshotPinLedger.find(connection, tenantId, pinOwner, false));
    }

    @Override
    public Optional<SnapshotPinIntent> loadAuthorizedSnapshotPin(String tenantId, String pinOwner) {
        requireText(tenantId, "tenantId");
        requireText(pinOwner, "pinOwner");
        return inTransaction("authorize exact snapshot submission", connection -> {
            Optional<SnapshotPinIntent> observed = PostgresSnapshotPinLedger.find(
                    connection, tenantId, pinOwner, false);
            if (observed.isPresent()) {
                var authority = observed.orElseThrow().authority();
                transactionAuthority.requireCurrent(connection, tenantId, authority.principal(),
                        authority.authorizationScope());
            }
            return observed;
        });
    }

    @Override
    public Optional<SnapshotPinIntent> findSnapshotPinForJob(String tenantId, String jobId) {
        requireText(tenantId, "tenantId");
        requireText(jobId, "jobId");
        return inTransaction("find job source snapshot pin", connection ->
                PostgresSnapshotPinLedger.findForJob(connection, tenantId, jobId));
    }

    @Override
    public Optional<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin>
            loadAuthorizedGeneratedValueSnapshotPin(String tenantId, String jobId) {
        requireText(tenantId, "tenantId");
        requireText(jobId, "jobId");
        return inTransaction("authorize generated value source hold", connection -> {
            var observed = GeneratedValueSnapshotPinLedger.findForJob(connection, tenantId, jobId);
            if (observed.isPresent()) {
                var authority = observed.orElseThrow().reservation().authority();
                transactionAuthority.requireCurrent(connection, tenantId, authority.principal(),
                        authority.authorizationScope());
            }
            return observed;
        });
    }

    @Override
    public void retainGeneratedValueSnapshotPinForExecution(String tenantId, String jobId, String artifactId,
            String generation, String sourceId, String sourceSnapshot, String catalogDeploymentSha256,
            org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity expected,
            String executionId) {
        requireText(tenantId, "tenantId");
        requireText(executionId, "executionId");
        inTransaction("retain generated value source for execution", connection -> {
            GeneratedValueSnapshotPinLedger.retainForExecution(connection, tenantId, jobId, artifactId,
                    generation, sourceId, sourceSnapshot, catalogDeploymentSha256, expected, executionId);
            return null;
        });
    }

    @Override
    public List<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin>
            listGeneratedValueSnapshotPinCleanup(int limit, Instant cutoff, Instant now) {
        return inTransaction("list drained generated value snapshot holds", connection ->
                GeneratedValueSnapshotPinLedger.cleanupCandidates(connection, limit, cutoff, now));
    }

    @Override
    public Optional<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin>
            claimGeneratedValueSnapshotPinCleanup(String tenantId, String pinOwner, Instant cutoff, Instant now) {
        return inTransaction("claim drained generated value snapshot hold", connection ->
                GeneratedValueSnapshotPinLedger.claimCleanup(connection, tenantId, pinOwner, cutoff, now));
    }

    @Override
    public boolean markGeneratedValueSnapshotPinReleased(String tenantId, String pinOwner, Instant now) {
        return inTransaction("complete generated value source release", connection ->
                GeneratedValueSnapshotPinLedger.markReleased(connection, tenantId, pinOwner, now));
    }

    @Override
    public void createSnapshotPinnedJob(
            GenerationJob job, GenerationDispatchSpec dispatchSpec,
            List<GenerationPage> pages, String pinOwner) {
        requireText(pinOwner, "pinOwner");
        List<GenerationPage> immutablePages =
                PostgresGenerationAdmission.validateNewJob(job, dispatchSpec, pages);
        inTransaction("create snapshot-pinned artifact build job", connection -> {
            createJob(transactionAuthority, connection, job, dispatchSpec, immutablePages);
            PostgresSnapshotPinLedger.bindJob(connection, job, dispatchSpec, pinOwner);
            return null;
        });
    }

    @Override
    public List<SnapshotPinIntent> listSnapshotPinCleanupCandidates(
            int limit, Instant orphanGraceCutoff, Instant droppedGraceCutoff) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        Objects.requireNonNull(orphanGraceCutoff, "orphanGraceCutoff");
        Objects.requireNonNull(droppedGraceCutoff, "droppedGraceCutoff");
        return inTransaction("list source snapshot pin cleanup", connection ->
                PostgresSnapshotPinLedger.cleanupCandidates(
                        connection, limit, orphanGraceCutoff, droppedGraceCutoff));
    }

    @Override
    public Optional<SnapshotPinPressure> observeSnapshotPinPressure(int maxPerState, Instant observedAt) {
        if (maxPerState <= 0 || maxPerState > SnapshotPinPressure.MAX_PER_STATE) {
            throw new IllegalArgumentException("Native pin pressure observation limit must be between 1 and 1000");
        }
        Objects.requireNonNull(observedAt, "observedAt");
        return inTransaction("observe bounded Native snapshot pin pressure", connection ->
                Optional.of(PostgresSnapshotPinLedger.observePressure(connection, maxPerState, observedAt)));
    }

    @Override
    public List<SnapshotPinIntent> listUnboundSnapshotPinsForRecovery(int limit, Instant retryCutoff) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        Objects.requireNonNull(retryCutoff, "retryCutoff");
        return inTransaction("list unbound source snapshot recovery", connection ->
                PostgresSnapshotPinLedger.listForRecovery(connection, limit, retryCutoff));
    }

    @Override
    public Optional<SnapshotPinIntent> claimSnapshotPinRecovery(
            String tenantId, String pinOwner, Instant retryCutoff, Instant now) {
        requireText(tenantId, "tenantId");
        requireText(pinOwner, "pinOwner");
        Objects.requireNonNull(retryCutoff, "retryCutoff");
        Objects.requireNonNull(now, "now");
        return inTransaction("claim unbound source snapshot recovery", connection ->
                PostgresSnapshotPinLedger.claimRecovery(connection, tenantId, pinOwner, retryCutoff, now));
    }

    @Override
    public void retainSnapshotPinForExecution(
            String tenantId, String artifactId, String generation,
            String sourceSnapshot, String executionId) {
        requireText(tenantId, "tenantId");
        requireText(artifactId, "artifactId");
        requireText(generation, "generation");
        requireText(sourceSnapshot, "sourceSnapshot");
        requireText(executionId, "executionId");
        inTransaction("retain artifact source snapshot for execution", connection -> {
            PostgresSnapshotPinLedger.retainForExecution(
                    connection, tenantId, artifactId, generation, sourceSnapshot, executionId);
            return null;
        });
    }

    private static void createJob(
            GenerationTransactionAuthority transactionAuthority, Connection connection, GenerationJob job,
            GenerationDispatchSpec dispatchSpec,
            List<GenerationPage> immutablePages) throws SQLException {
        transactionAuthority.requireCurrent(connection, dispatchSpec);
        Optional<GenerationJob> existing = findJob(
                connection, job.tenantId(), job.jobId(), true);
        if (existing.isPresent()) {
            validateIdempotentCreate(
                    connection, existing.orElseThrow(), job, dispatchSpec, immutablePages);
            return;
        }
        PostgresGenerationJobInsertion.insertJob(connection, job);
        PostgresGenerationExecutionRoutes.insertRoute(connection, job.tenantId(), job.jobId());
        String graphSha256 = insertDispatchSpec(connection, dispatchSpec);
        PostgresGenerationStageExchangeStore.insertGraphEdges(connection, dispatchSpec, graphSha256);
        for (GenerationPage page : immutablePages) {
            insertPage(connection, job.tenantId(), page, job.createdAt());
        }
        for (GenerationPage page : immutablePages) {
            insertSplits(connection, job.tenantId(), page);
            insertDependencies(connection, job.tenantId(), page);
        }
    }

    /**
     * Inserts the canonical job, graph and page allocations in a caller-owned PostgreSQL transaction.
     * Current authorization and idempotency use this same connection; the caller owns commit/rollback.
     */
    @Override
    public void createJob(Connection connection, GenerationJob job,
            GenerationDispatchSpec dispatchSpec, List<GenerationPage> pages) throws SQLException {
        Objects.requireNonNull(connection, "connection");
        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException("artifact creation requires an explicit caller-owned transaction");
        }
        createJob(transactionAuthority, connection, job, dispatchSpec,
                PostgresGenerationAdmission.validateNewJob(job, dispatchSpec, pages));
    }

    @Override
    public List<RunnableJob> listRunnableJobs(int limit, long availableMemoryBytes, Instant now) {
        if (limit <= 0 || availableMemoryBytes < 0) {
            throw new IllegalArgumentException("Expected a positive limit and nonnegative Worker capacity");
        }
        Objects.requireNonNull(now, "now must not be null");
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT j.tenant_id,j.job_id,s.max_memory_bytes FROM artifact_build_jobs j "
                             + "JOIN artifact_build_dispatch_specs s ON s.tenant_id=j.tenant_id AND s.job_id=j.job_id "
                             + "WHERE s.max_memory_bytes<=? AND j.state IN ('QUEUED','RUNNING') AND EXISTS ("
                             + "SELECT 1 FROM artifact_build_pages p "
                             + "WHERE p.tenant_id=j.tenant_id AND p.job_id=j.job_id "
                             + "AND ((p.state='PENDING' AND p.next_available_at<=?) "
                             + "OR (p.state='LEASED' AND p.lease_expires_at<?)) "
                             + PostgresGenerationPageSelection.READY_PAGE_INPUTS + ") "
                             + "ORDER BY j.updated_at,j.tenant_id,j.job_id LIMIT ?")) {
            statement.setLong(1, availableMemoryBytes);
            setInstant(statement, 2, now);
            setInstant(statement, 3, now);
            statement.setInt(4, limit);
            List<RunnableJob> jobs = new ArrayList<>();
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    jobs.add(new RunnableJob(new GenerationJobKey(result.getString(1), result.getString(2)),
                            result.getLong(3)));
                }
            }
            return List.copyOf(jobs);
        } catch (SQLException e) {
            throw failure("list runnable artifact jobs", e);
        }
    }

    @Override
    public boolean deferUnqualifiedRunnableJob(
            GenerationJob observed, Instant nextAvailableAt, String reason, Instant now) {
        Objects.requireNonNull(observed, "observed job");
        Objects.requireNonNull(nextAvailableAt, "next available at");
        Objects.requireNonNull(now, "observation time");
        if (!nextAvailableAt.isAfter(now)) {
            throw new IllegalArgumentException("Unqualified source deferral requires a positive retry delay");
        }
        if (observed.state() != GenerationJobState.QUEUED && observed.state() != GenerationJobState.RUNNING) {
            return false;
        }
        return inTransaction("defer unqualified artifact source", connection -> {
            transactionAuthority.requireCurrent(connection, observed.tenantId(), observed.jobId());
            var current = findJob(connection, observed.tenantId(), observed.jobId(), true);
            if (current.filter(observed::equals).isEmpty()) return false;
            // Same job-before-page lock order as normal claiming. Even an
            // expired-leased-only job must move past the bounded queue prefix;
            // its lease and attempt remain untouched for the exact owner.
            try (PreparedStatement statement = connection.prepareStatement(
                    "UPDATE artifact_build_jobs SET updated_at=GREATEST(?,updated_at+INTERVAL '1 microsecond'), "
                            + "failure_reason=? WHERE tenant_id=? AND job_id=?")) {
                setInstant(statement, 1, now);
                statement.setString(2, normalizeFailure(reason));
                statement.setString(3, observed.tenantId());
                statement.setString(4, observed.jobId());
                if (statement.executeUpdate() != 1) return false;
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "UPDATE artifact_build_pages SET next_available_at=?,failure_reason=?,"
                            + "updated_at=GREATEST(updated_at,?) WHERE tenant_id=? AND job_id=? "
                            + "AND state='PENDING' AND next_available_at<?")) {
                setInstant(statement, 1, nextAvailableAt);
                statement.setString(2, normalizeFailure(reason));
                setInstant(statement, 3, now);
                statement.setString(4, observed.tenantId());
                statement.setString(5, observed.jobId());
                setInstant(statement, 6, nextAvailableAt);
                statement.executeUpdate();
            }
            return true;
        });
    }

    @Override
    public List<GenerationJobKey> listReadyForPublication(int limit, Instant now) {
        if (limit <= 0) throw new IllegalArgumentException("limit must be positive");
        Objects.requireNonNull(now, "now must not be null");
        try (Connection connection = dataSource.getConnection()) {
            return publicationCandidates.listReady(connection, limit, now);
        } catch (SQLException e) {
            throw failure("list publishable artifact jobs", e);
        }
    }

    @Override
    public Optional<GenerationLease> claimNextPage(
            String tenantId, String jobId,
            org.pangrova.execution.api.ownership.ExecutionAnchor executionAnchor, long ownerEpoch,
            Duration leaseDuration, Instant now) {
        String leaseOwner = Objects.requireNonNull(executionAnchor, "executionAnchor").ownerId();
        if (!new GenerationJobKey(tenantId, jobId).executionId().equals(executionAnchor.executionId())) {
            throw new IllegalArgumentException("execution anchor belongs to another artifact job");
        }
        requireLeaseRequest(tenantId, jobId, leaseOwner, ownerEpoch, leaseDuration, now);
        return inTransaction("claim artifact build page", connection -> {
            var context = PostgresCurrentGenerationAuthority.resolve(
                    transactionAuthority, executionFence, connection, tenantId, jobId,
                    org.pangrova.generation.api.execution.GenerationExecutionOwner.from(executionAnchor));
            PostgresGenerationStageExchangeStore.lockValidatedBarriers(connection, context);
            GenerationJob job = findJob(connection, tenantId, jobId, true).orElse(null);
            if (job == null || terminal(job.state())) {
                return Optional.empty();
            }
            var graph = context.dispatchSpec().stageGraph();
            boolean relational = graph.purpose() == GenerationGraphPurpose.RELATIONAL_EXPORT;
            PageRow page = selectClaimablePage(connection, tenantId, jobId, now, relational).orElse(null);
            if (page == null) {
                return Optional.empty();
            }
            if (graph.requireStage(page.stageId()).pageKind() != page.kind()) {
                throw new IllegalStateException("Durable page kind differs from its graph");
            }
            boolean readsSplits = !relational
                    || graph.exchanges().stream().noneMatch(edge -> edge.downstreamStageId() == page.stageId());
            executionFence.requireAnchor(connection, tenantId, jobId, context.executionAnchor());
            var claimed = PostgresGenerationPageClaim.claim(
                    connection, page, executionAnchor, ownerEpoch, leaseDuration, now, readsSplits);
            // An exhausted attempt may fail the page/job even without a returned lease.
            executionFence.requireAnchor(connection, tenantId, jobId, context.executionAnchor());
            return claimed;
        });
    }

    @Override
    public Optional<Instant> renewPage(
            GenerationLease lease, Duration leaseDuration, Instant now) {
        Objects.requireNonNull(lease, "lease must not be null");
        requirePositiveDuration(leaseDuration);
        Objects.requireNonNull(now, "now must not be null");
        return inTransaction("renew authorized artifact build page", connection -> {
            transactionAuthority.requireCurrent(connection, lease.tenantId(), lease.jobId());
            executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
            var page = findPage(connection, lease.tenantId(), lease.jobId(), lease.pageId(), true).orElse(null);
            executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
            // A volatile predicate in an UPDATE can be evaluated before its row-lock wait.
            // Sample the database clock after the exact page is locked, not the ingress timestamp.
            var checkedAt = databaseClock(connection);
            var nextExpiry = now.plus(leaseDuration);
            if (!matchesLiveLease(page, lease, now) || !page.leaseExpiresAt().isAfter(checkedAt)
                    || !nextExpiry.isAfter(checkedAt)) {
                return Optional.empty();
            }
            Optional<Instant> renewed;
            try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE artifact_build_pages SET lease_expires_at=?, updated_at=? "
                        + "WHERE tenant_id=? AND job_id=? AND page_id=? AND state='LEASED' "
                        + "AND fencing_token=? AND lease_owner=? AND owner_epoch=? "
                        + "AND lease_expires_at>=? RETURNING lease_expires_at")) {
                setInstant(statement, 1, nextExpiry);
                setInstant(statement, 2, now);
                bindLeaseIdentity(statement, 3, lease);
                setInstant(statement, 9, now);
                try (ResultSet result = statement.executeQuery()) {
                    // Retain PostgreSQL's actual timestamp, not the JVM's requested nanosecond expiry.
                    renewed = result.next() ? Optional.of(getInstant(result, 1)) : Optional.empty();
                }
            }
            if (renewed.isPresent()) {
                var finalClock = databaseClock(connection);
                if (!page.leaseExpiresAt().isAfter(finalClock) || !renewed.orElseThrow().isAfter(finalClock)) {
                    throw new IllegalStateException("artifact page lease expired during renewal");
                }
                executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
            }
            return renewed;
        });
    }

    private static Instant databaseClock(Connection connection) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT clock_timestamp()");
                var result = statement.executeQuery()) {
            if (!result.next()) throw new SQLException("artifact lease database clock returned no row");
            return getInstant(result, 1);
        }
    }

    @Override
    public GeneratedAnnRead retainGeneratedAnnRead(GenerationManifest index,
            org.pangrova.execution.api.ownership.ExecutionAnchor query, String principal,
            java.util.Map<String, GeneratedAnnQuerySource> sources,
            GeneratedAnnModelCheck modelCheck) {
        return inTransaction("retain exact generated ANN query window", connection ->
                PostgresGeneratedAnnQueryRead.retain(connection, transactionAuthority, queryFence,
                        index, query, principal, sources, modelCheck));
    }

    @Override
    public boolean completePage(GenerationPageCompletion completion) {
        requireCompletion(completion);
        return inTransaction("complete artifact build page", connection ->
                PostgresGenerationCompletion.complete(transactionAuthority, executionFence, connection, completion));
    }

    @Override
    public boolean retryPage(
            GenerationLease lease, Instant nextAvailableAt,
            String failureReason, Instant now) {
        Objects.requireNonNull(lease, "lease must not be null");
        Objects.requireNonNull(nextAvailableAt, "nextAvailableAt must not be null");
        Objects.requireNonNull(now, "now must not be null");
        return inTransaction("retry artifact build page", connection -> {
            transactionAuthority.requireCurrent(connection, lease.tenantId(), lease.jobId());
            executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
            PageRow page = findPage(connection, lease.tenantId(), lease.jobId(),
                    lease.pageId(), true).orElse(null);
            if (!matchesLiveLease(page, lease, now)) {
                return false;
            }
            executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
            if (PostgresGenerationMultipartJournal.blocksReissue(connection, page)) {
                var failed = failPageInTransaction(connection, lease,
                        PostgresGenerationMultipartJournal.RECONCILIATION_REQUIRED, now);
                executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
                return failed;
            }
            if (page.attemptId() + 1 >= page.maxAttempts()) {
                failPageInTransaction(connection, lease, failureReason, now);
                executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
                return true;
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "UPDATE artifact_build_pages SET state='PENDING', next_available_at=?, "
                            + "lease_owner=NULL, lease_expires_at=NULL, failure_reason=?, "
                            + "updated_at=? WHERE tenant_id=? AND job_id=? AND page_id=? "
                            + "AND state='LEASED' "
                            + "AND fencing_token=? AND owner_epoch=?")) {
                setInstant(statement, 1, nextAvailableAt);
                statement.setString(2, normalizeFailure(failureReason));
                setInstant(statement, 3, now);
                statement.setString(4, lease.tenantId());
                statement.setString(5, lease.jobId());
                statement.setString(6, lease.pageId());
                statement.setLong(7, lease.fencingToken());
                statement.setLong(8, lease.ownerEpoch());
                boolean changed = statement.executeUpdate() == 1;
                if (changed) {
                    executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
                }
                return changed;
            }
        });
    }

    @Override
    public boolean failPage(
            GenerationLease lease, String failureReason, Instant now) {
        Objects.requireNonNull(lease, "lease must not be null");
        Objects.requireNonNull(now, "now must not be null");
        return inTransaction("fail artifact build page", connection -> {
            transactionAuthority.requireCurrent(connection, lease.tenantId(), lease.jobId());
            executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
            var failed = failPageInTransaction(connection, lease, failureReason, now);
            if (failed) {
                executionFence.requireAnchor(connection, lease.tenantId(), lease.jobId(), lease.executionAnchor());
            }
            return failed;
        });
    }

    @Override
    public Optional<GenerationJob> findJob(String tenantId, String jobId) {
        return reader.findJob(tenantId, jobId);
    }

    @Override
    public Optional<GenerationJobKey> findExecutionJob(String executionId) {
        return reader.findExecutionJob(executionId);
    }

    @Override
    public Optional<GenerationDispatchSpec> findDispatchSpec(
            String tenantId, String jobId) {
        return reader.findDispatchSpec(tenantId, jobId);
    }

    @Override
    public GenerationDispatchSpec loadAuthorizedDispatchSpec(String tenantId, String jobId) {
        return inTransaction("load authorized artifact work", connection ->
                transactionAuthority.requireCurrent(connection, tenantId, jobId));
    }

    @Override
    public Optional<org.pangrova.generation.api.publication.GenerationManifest>
            findPublishedGeneration(
                    String tenantId, String artifactId,
                    String generation, String sourceSnapshot) {
        return reader.findPublishedGeneration(
                tenantId, artifactId, generation, sourceSnapshot);
    }

    @Override
    public List<GenerationOutput> loadCompleteOutputs(String tenantId, String jobId) {
        return reader.loadCompleteOutputs(tenantId, jobId);
    }

    @Override
    public List<GenerationOutput> loadDependencyOutputs(
            String tenantId, String jobId, List<String> dependencyPageIds) {
        return reader.loadDependencyOutputs(tenantId, jobId, dependencyPageIds);
    }

    @Override
    public List<GenerationOutput> loadPublishedOutputs(
            String tenantId, String jobId, Set<String> sourceObjectIds) {
        return reader.loadPublishedOutputs(tenantId, jobId, sourceObjectIds);
    }

    @Override
    public boolean matchesPublishedSplits(
            String tenantId, String jobId, Map<String, String> sourceSplitSha256) {
        return reader.matchesPublishedSplits(tenantId, jobId, sourceSplitSha256);
    }

    @Override
    public Map<String, org.pangrova.generation.api.page.GenerationSplit> loadPublishedSourceSplits(
            String tenantId, String jobId, Set<String> sourceObjectIds) {
        return reader.loadPublishedSourceSplits(tenantId, jobId, sourceObjectIds);
    }

    @Override
    public Optional<GenerationJob> claimReadyForPublication(
            String tenantId, String jobId,
            org.pangrova.execution.api.ownership.ExecutionAnchor executionAnchor, long ownerEpoch,
            Duration leaseDuration, Instant now) {
        String owner = Objects.requireNonNull(executionAnchor, "executionAnchor").ownerId();
        requireLeaseRequest(tenantId, jobId, owner, ownerEpoch, leaseDuration, now);
        return inTransaction("claim artifact publication", connection -> {
            transactionAuthority.requireCurrent(connection, tenantId, jobId);
            executionFence.requireAnchor(connection, tenantId, jobId, executionAnchor);
            GenerationJob job = findJob(connection, tenantId, jobId, true).orElse(null);
            if (job == null || job.state() != GenerationJobState.READY_TO_PUBLISH) {
                return Optional.empty();
            }
            PublicationLease current = loadPublicationLease(connection, tenantId, jobId);
            if (current.expiresAt() != null && current.expiresAt().isAfter(now)
                    && (!owner.equals(current.owner()) || ownerEpoch != current.ownerEpoch())
                    && publicationCandidates.hasLiveOwner(connection, tenantId, jobId)) {
                return Optional.empty();
            }
            executionFence.requireAnchor(connection, tenantId, jobId, executionAnchor);
            long nextFence = Math.addExact(job.publicationFencingToken(), 1L);
            try (PreparedStatement statement = connection.prepareStatement(
                    "UPDATE artifact_build_jobs SET publication_owner=?, "
                            + "publication_owner_epoch=?, publication_fencing_token=?, "
                            + "publication_lease_expires_at=?, updated_at=?, "
                            + "publication_execution_owner_id=?, publication_execution_owner_incarnation=?, "
                            + "publication_execution_owner_token=? "
                            + "WHERE tenant_id=? AND job_id=? AND state='READY_TO_PUBLISH' "
                            + "AND publication_fencing_token=?")) {
                int parameter = 1;
                statement.setString(parameter++, owner);
                statement.setLong(parameter++, ownerEpoch);
                statement.setLong(parameter++, nextFence);
                setInstant(statement, parameter++, now.plus(leaseDuration));
                setInstant(statement, parameter++, now);
                statement.setString(parameter++, executionAnchor.ownerId());
                statement.setString(parameter++, executionAnchor.ownerIncarnation());
                statement.setLong(parameter++, executionAnchor.fencingToken());
                statement.setString(parameter++, tenantId);
                statement.setString(parameter++, jobId);
                statement.setLong(parameter, job.publicationFencingToken());
                if (statement.executeUpdate() != 1) {
                    throw new IllegalStateException("artifact publication fence was lost");
                }
            }
            var claimed = findJob(connection, tenantId, jobId, false);
            executionFence.requireAnchor(connection, tenantId, jobId, executionAnchor);
            return claimed;
        });
    }

    @Override
    public boolean markPublished(
            String tenantId, String jobId, String owner, long ownerEpoch,
            long publicationFencingToken, Instant now) {
        requireText(tenantId, "tenantId");
        requireText(jobId, "jobId");
        requireText(owner, "owner");
        Objects.requireNonNull(now, "now must not be null");
        if (ownerEpoch <= 0 || publicationFencingToken <= 0) {
            throw new IllegalArgumentException("publication epoch and fence must be positive");
        }
        return inTransaction("mark authorized artifact published", connection -> {
            transactionAuthority.requireCurrent(connection, tenantId, jobId);
            var candidate = findJob(connection, tenantId, jobId, false);
            if (candidate.isEmpty() || candidate.orElseThrow().state() != GenerationJobState.READY_TO_PUBLISH) {
                return false;
            }
            executionFence.requirePublication(connection, tenantId, jobId);
            try (var statement = connection.prepareStatement(
                "UPDATE artifact_build_jobs SET state='PUBLISHED', "
                        + "publication_lease_expires_at=NULL, failure_reason=NULL, updated_at=? "
                        + "WHERE tenant_id=? AND job_id=? AND state='READY_TO_PUBLISH' "
                        + "AND publication_owner=? AND publication_owner_epoch=? "
                        + "AND publication_fencing_token=? "
                        + "AND publication_lease_expires_at>=?")) {
                setInstant(statement, 1, now);
                statement.setString(2, tenantId);
                statement.setString(3, jobId);
                statement.setString(4, owner);
                statement.setLong(5, ownerEpoch);
                statement.setLong(6, publicationFencingToken);
                setInstant(statement, 7, now);
                return statement.executeUpdate() == 1;
            }
        });
    }

    @Override
    public boolean deferPublication(
            GenerationJob claim, String owner, long ownerEpoch,
            Instant nextAvailableAt, String failureReason, Instant now) {
        Objects.requireNonNull(claim, "claim must not be null");
        String tenantId = claim.tenantId();
        String jobId = claim.jobId();
        long publicationFencingToken = claim.publicationFencingToken();
        requireText(tenantId, "tenantId");
        requireText(jobId, "jobId");
        requireText(owner, "owner");
        Objects.requireNonNull(nextAvailableAt, "nextAvailableAt must not be null");
        Objects.requireNonNull(now, "now must not be null");
        if (ownerEpoch <= 0 || publicationFencingToken <= 0) {
            throw new IllegalArgumentException("publication epoch and fence must be positive");
        }
        if (!nextAvailableAt.isAfter(now)) {
            throw new IllegalArgumentException("nextAvailableAt must be after now");
        }
        String normalizedFailure = normalizeFailure(failureReason);
        return inTransaction("defer authorized artifact publication", connection -> {
            transactionAuthority.requireCurrent(connection, tenantId, jobId);
            executionFence.requirePublication(connection, tenantId, jobId);
            try (var statement = connection.prepareStatement(
                "UPDATE artifact_build_jobs SET publication_lease_expires_at=?, "
                        + "failure_reason=?, updated_at=? "
                        + "WHERE tenant_id=? AND job_id=? AND state='READY_TO_PUBLISH' "
                        + "AND publication_owner=? AND publication_owner_epoch=? "
                        + "AND publication_fencing_token=?")) {
                setInstant(statement, 1, nextAvailableAt);
                statement.setString(2, normalizedFailure);
                setInstant(statement, 3, now);
                statement.setString(4, tenantId);
                statement.setString(5, jobId);
                statement.setString(6, owner);
                statement.setLong(7, ownerEpoch);
                statement.setLong(8, publicationFencingToken);
                boolean changed = statement.executeUpdate() == 1;
                if (changed) {
                    executionFence.requirePublication(connection, tenantId, jobId);
                }
                return changed;
            }
        });
    }

    @Override
    public boolean cancelJob(String tenantId, String jobId, String reason, Instant now) {
        requireText(tenantId, "tenantId");
        requireText(jobId, "jobId");
        Objects.requireNonNull(now, "now");
        return inTransaction("cancel revoked artifact work", connection ->
                PostgresGenerationRevocation.cancel(connection, tenantId, jobId, normalizeFailure(reason), now));
    }

    @Override
    public boolean cancelPublicationClaim(
            GenerationJob claim, String owner, long ownerEpoch, String reason, Instant now) {
        Objects.requireNonNull(claim, "claim");
        requireText(owner, "owner");
        Objects.requireNonNull(now, "now");
        if (ownerEpoch <= 0 || claim.publicationFencingToken() <= 0) {
            throw new IllegalArgumentException("publication epoch and fence must be positive");
        }
        return inTransaction("cancel exact artifact publication claim", connection ->
                PostgresGenerationRevocation.cancelPublication(
                        connection, claim, owner, ownerEpoch, normalizeFailure(reason), now));
    }

    @Override
    public List<org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildStatus>
            listOwnedGeneratedValueBuilds(
                    org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target) {
        return inTransaction("read owned generated jobs", connection ->
                PostgresGeneratedValueJobControl.status(connection, transactionAuthority, target));
    }

    @Override
    public int resumeOwnedGeneratedValueBuild(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String artifactId, Instant now) {
        requireText(artifactId, "artifactId");
        Objects.requireNonNull(now, "now");
        return inTransaction("resume owned generated job", connection ->
                PostgresGeneratedValueJobControl.resume(connection, transactionAuthority, target, artifactId, now));
    }

    @Override
    public int cancelOwnedGeneratedValueBuilds(
            org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget target,
            String artifactId, Instant now) {
        requireText(artifactId, "artifactId");
        Objects.requireNonNull(now, "now");
        return inTransaction("cancel owned generated jobs", connection ->
                PostgresGeneratedValueJobControl.cancel(connection, transactionAuthority, target, artifactId, now));
    }

    @Override
    public int cancelArtifactBuilds(String tenantId, String artifactId, Instant now) {
        requireText(tenantId, "tenantId");
        requireText(artifactId, "artifactId");
        Objects.requireNonNull(now, "now must not be null");
        return inTransaction("cancel artifact builds", connection ->
                PostgresGenerationRevocation.cancelArtifact(connection, tenantId, artifactId, now));
    }

}
