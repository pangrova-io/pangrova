package org.pangrova.persistence.generation.postgresql.job;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.enums.MultipartPhase;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipart.Verification;

import static org.pangrova.generation.api.execution.GenerationMultipart.MAX_PAGE;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;
import org.pangrova.persistence.generation.api.exception.GenerationStorageException;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal;
import org.pangrova.persistence.generation.postgresql.execution.PostgresCurrentGenerationAuthority;
import org.pangrova.persistence.jdbc.api.generation.GenerationExecutionTransactionFence;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/**
 * Durable original multipart ACKs for ordered Native tabular artifacts. The existing
 * generation transaction owns the exact job and page; provider calls occur after commit.
 */
public final class PostgresGenerationMultipartJournal extends PostgresGenerationJobStoreMappings
        implements GenerationMultipartJournal {
    private static final String IDENTITY =
            "tenant_id=? AND job_id=? AND page_id=? AND fencing_token=? AND object_ordinal=?";
    private static final int MAX_TARGET_URI_LENGTH = 2048;
    private final GenerationTransactionAuthority authority;
    private final GenerationExecutionTransactionFence executionFence;

    public PostgresGenerationMultipartJournal(DataSource dataSource, GenerationTransactionAuthority authority,
            GenerationExecutionTransactionFence executionFence) {
        super(dataSource);
        this.authority = Objects.requireNonNull(authority);
        this.executionFence = Objects.requireNonNull(executionFence);
    }

    @Override
    public State reserve(GenerationLease lease, Draft draft, Optional<String> preparedTarget, Instant now) {
        Objects.requireNonNull(draft);
        Objects.requireNonNull(preparedTarget);
        return current(lease, now, (connection, context) -> {
            String target = target(context.job(), lease, draft);
            if (preparedTarget.isPresent() && !preparedTarget.orElseThrow().equals(target)) {
                throw new IllegalArgumentException("Native multipart draft differs from the original target");
            }
            var existing = find(connection, lease, draft.ordinal());
            if (existing.isPresent()) {
                State state = existing.orElseThrow();
                if (!state.draft().equals(draft) || !state.targetUri().equals(target)) {
                    throw new IllegalStateException("Multipart draft differs from original durable content");
                }
                return state;
            }
            long reserved = Math.addExact(reservedBytes(connection, lease), draft.sizeBytes());
            context.contract().requireMultipartDraft(draft.sizeBytes(), reserved, context.maxSpillBytes());
            JdbcObjectVersionCustodyFence.requireExtentPackAvailable(connection,
                    PackRegistration.fromUri(target, null,
                            uri -> StorageObjectScope.canonical("s3", uri)).stream().toList());
            try (var insert = connection.prepareStatement("""
                    INSERT INTO artifact_multipart_transfers (tenant_id,job_id,page_id,fencing_token,object_ordinal,
                        attempt_id,owner_epoch,execution_owner_id,execution_owner_incarnation,execution_owner_token,
                        target_uri,content_sha256,size_bytes,phase,updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,'RESERVED',?)
                    """)) {
                identity(insert, 1, lease, draft.ordinal());
                int index = 6;
                insert.setInt(index++, lease.attemptId());
                insert.setLong(index++, lease.ownerEpoch());
                var original = GenerationExecutionOwner.from(lease.executionAnchor());
                insert.setString(index++, original.ownerId());
                insert.setString(index++, original.ownerIncarnation());
                insert.setLong(index++, original.fencingToken());
                insert.setString(index++, target);
                insert.setString(index++, draft.sha256());
                insert.setLong(index++, draft.sizeBytes());
                setInstant(insert, index, now);
                insert.executeUpdate();
            }
            return new State(draft, target, MultipartPhase.RESERVED, Optional.empty(),
                    0, Optional.empty(), Optional.empty());
        });
    }

    @Override
    public State load(GenerationLease lease, int ordinal, Instant now) {
        return current(lease, now, (connection, context) -> requireState(connection, lease, ordinal));
    }

    @Override
    public State beginInitiation(GenerationLease lease, int ordinal, Instant now) {
        return phase(lease, ordinal, now, MultipartPhase.RESERVED, MultipartPhase.INITIATING);
    }

    @Override
    public State recordUpload(GenerationLease lease, int ordinal, String originalUploadId, Instant now) {
        Objects.requireNonNull(originalUploadId);
        return acknowledge(lease, ordinal, now, Optional.empty(), (connection, context) -> {
            var state = requireState(connection, lease, ordinal);
            if (state.uploadId().filter(originalUploadId::equals).isPresent()) return state;
            requirePhase(state, MultipartPhase.INITIATING);
            return update(connection, lease, state, MultipartPhase.UPLOADING, Optional.of(originalUploadId), 0,
                    Optional.empty(), now);
        });
    }

    @Override
    public State beginPart(GenerationLease lease, int ordinal, int part, Instant now) {
        return current(lease, now, (connection, context) -> {
            var state = requireState(connection, lease, ordinal);
            requirePhase(state, MultipartPhase.UPLOADING);
            if (part != state.acknowledgedParts() + 1 || part > state.draft().partCount()) {
                throw new IllegalStateException("Multipart part differs from the next original window");
            }
            return updatePhase(connection, lease, state, MultipartPhase.PART_ISSUED, now);
        });
    }

    @Override
    public State recordPart(GenerationLease lease, int ordinal, String uploadId, Part original, Instant now) {
        Objects.requireNonNull(original);
        return acknowledge(lease, ordinal, now, Optional.of(original), (connection, context) -> {
            var state = requireState(connection, lease, ordinal);
            requireUpload(state, uploadId);
            if (original.number() <= state.acknowledgedParts()) {
                if (!part(connection, lease, ordinal, original.number()).filter(original::equals).isPresent()) {
                    throw new IllegalStateException("Multipart receipt differs from persisted original part");
                }
                return state;
            }
            requirePhase(state, MultipartPhase.PART_ISSUED);
            if (original.number() != state.acknowledgedParts() + 1
                    || original.sizeBytes() != state.draft().partSize(original.number())) {
                throw new IllegalStateException("Multipart original part differs from its planned byte window");
            }
            try (var insert = connection.prepareStatement("""
                    INSERT INTO artifact_multipart_parts (tenant_id,job_id,page_id,fencing_token,object_ordinal,
                        part_number,size_bytes,etag) VALUES (?,?,?,?,?,?,?,?)
                    """)) {
                identity(insert, 1, lease, ordinal);
                insert.setInt(6, original.number());
                insert.setLong(7, original.sizeBytes());
                insert.setString(8, original.etag());
                insert.executeUpdate();
            }
            return update(connection, lease, state, MultipartPhase.UPLOADING, state.uploadId(), original.number(),
                    Optional.empty(), now);
        });
    }

    @Override
    public List<Part> partsAfter(GenerationLease lease, int ordinal, int afterPart, Instant now) {
        return current(lease, now, (connection, context) -> {
            var state = requireState(connection, lease, ordinal);
            if (afterPart < 0 || afterPart > state.acknowledgedParts()) {
                throw new IllegalArgumentException("Multipart cursor is outside its original receipts");
            }
            var result = new ArrayList<Part>();
            try (var select = connection.prepareStatement(
                    "SELECT part_number,size_bytes,etag FROM artifact_multipart_parts WHERE " + IDENTITY
                            + " AND part_number>? ORDER BY part_number LIMIT ?")) {
                identity(select, 1, lease, ordinal);
                select.setInt(6, afterPart);
                select.setInt(7, MAX_PAGE);
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        var part = new Part(rows.getInt(1), rows.getLong(2), rows.getString(3));
                        if (part.number() != afterPart + result.size() + 1
                                || part.sizeBytes() != state.draft().partSize(part.number())) {
                            throw new IllegalStateException("Multipart original receipts are not contiguous");
                        }
                        result.add(part);
                    }
                }
            }
            if (result.size() != Math.min(MAX_PAGE, state.acknowledgedParts() - afterPart)) {
                throw new IllegalStateException("Multipart durable receipt page is incomplete");
            }
            return List.copyOf(result);
        });
    }

    @Override
    public State beginCompletion(GenerationLease lease, int ordinal, Instant now) {
        return current(lease, now, (connection, context) -> {
            var state = requireState(connection, lease, ordinal);
            requirePhase(state, MultipartPhase.UPLOADING);
            if (state.acknowledgedParts() != state.draft().partCount()) {
                throw new IllegalStateException("Multipart completion requires all original parts");
            }
            return updatePhase(connection, lease, state, MultipartPhase.COMPLETING, now);
        });
    }

    @Override
    public State recordCompletion(GenerationLease lease, int ordinal, String uploadId,
            Completion original, Instant now) {
        Objects.requireNonNull(original);
        return acknowledge(lease, ordinal, now, Optional.empty(), (connection, context) -> {
            var state = requireState(connection, lease, ordinal);
            requireUpload(state, uploadId);
            if (state.completion().filter(original::equals).isPresent()) return state;
            requirePhase(state, MultipartPhase.COMPLETING);
            return update(connection, lease, state, MultipartPhase.COMPLETED, state.uploadId(),
                    state.acknowledgedParts(), Optional.of(original), now);
        });
    }

    @Override
    public State recordVerified(GenerationLease lease, int ordinal, Verification original, Instant now) {
        Objects.requireNonNull(original);
        return acknowledge(lease, ordinal, now, Optional.empty(), (connection, context) -> {
            var state = requireState(connection, lease, ordinal);
            requirePhase(state, MultipartPhase.COMPLETED);
            var expected = context.contract().multipartRevision(state.targetUri(),
                    state.completion().orElseThrow().versionId(), state.draft().sizeBytes());
            if (!expected.equals(original.revision())
                    || !Sha256Digests.equalSha256(state.draft().sha256(), original.observedSha256())) {
                throw new IllegalStateException("Multipart exact readback differs from original completed draft");
            }
            if (state.verification().filter(original::equals).isPresent()) return state;
            try (var update = connection.prepareStatement("""
                    UPDATE artifact_multipart_transfers SET readback_provider=?,readback_scope_sha256=?,
                        readback_object_key=?,readback_sha256=?,readback_at=?,updated_at=?
                    WHERE
                    """ + IDENTITY)) {
                update.setString(1, original.revision().provider().name());
                update.setString(2, original.revision().scopeSha256());
                update.setString(3, original.revision().objectKey());
                update.setString(4, original.observedSha256());
                setInstant(update, 5, now);
                setInstant(update, 6, now);
                identity(update, 7, lease, ordinal);
                if (update.executeUpdate() != 1) throw new IllegalStateException("Multipart readback row disappeared");
            }
            return new State(state.draft(), state.targetUri(), state.phase(), state.uploadId(),
                    state.acknowledgedParts(), state.completion(), Optional.of(original));
        });
    }

    @Override
    public State beginAbort(GenerationLease lease, int ordinal, Instant now) {
        return phase(lease, ordinal, now, MultipartPhase.UPLOADING, MultipartPhase.ABORTING);
    }

    @Override
    public State recordAbort(GenerationLease lease, int ordinal, String uploadId, Instant now) {
        return acknowledge(lease, ordinal, now, Optional.empty(), (connection, context) -> {
            var state = requireState(connection, lease, ordinal);
            requireUpload(state, uploadId);
            if (state.phase() == MultipartPhase.ABORTED) return state;
            requirePhase(state, MultipartPhase.ABORTING);
            return updatePhase(connection, lease, state, MultipartPhase.ABORTED, now);
        });
    }

    private State phase(GenerationLease lease, int ordinal, Instant now, MultipartPhase before, MultipartPhase after) {
        return current(lease, now, (connection, context) -> {
            var state = requireState(connection, lease, ordinal);
            requirePhase(state, before);
            return updatePhase(connection, lease, state, after, now);
        });
    }

    private static State updatePhase(Connection connection, GenerationLease lease, State state, MultipartPhase phase,
            Instant now) throws SQLException {
        return update(connection, lease, state, phase, state.uploadId(), state.acknowledgedParts(),
                state.completion(), now);
    }

    private static State update(Connection connection, GenerationLease lease, State previous, MultipartPhase phase,
            Optional<String> upload, int count, Optional<Completion> completion, Instant now) throws SQLException {
        var state = new State(previous.draft(), previous.targetUri(), phase, upload, count,
                completion, Optional.empty());
        try (var statement = connection.prepareStatement(
                "UPDATE artifact_multipart_transfers SET phase=?,upload_id=?,acknowledged_parts=?,"
                        + "version_id=?,completion_etag=?,updated_at=? WHERE " + IDENTITY)) {
            statement.setString(1, phase.name());
            statement.setString(2, upload.orElse(null));
            statement.setInt(3, count);
            statement.setString(4, completion.map(Completion::versionId).orElse(null));
            statement.setString(5, completion.map(Completion::etag).orElse(null));
            setInstant(statement, 6, now);
            identity(statement, 7, lease, state.draft().ordinal());
            if (statement.executeUpdate() != 1) throw new IllegalStateException("Multipart receipt row disappeared");
        }
        return state;
    }

    private static State requireState(Connection connection, GenerationLease lease, int ordinal) throws SQLException {
        return find(connection, lease, ordinal).orElseThrow(() ->
                new IllegalStateException("Multipart artifact has no original reservation"));
    }

    private static Optional<State> find(Connection connection, GenerationLease lease, int ordinal) throws SQLException {
        try (var select = connection.prepareStatement("""
                SELECT target_uri,content_sha256,size_bytes,phase,upload_id,acknowledged_parts,
                    version_id,completion_etag,attempt_id,owner_epoch,execution_owner_id,
                    execution_owner_incarnation,execution_owner_token,readback_provider,readback_scope_sha256,
                    readback_object_key,readback_sha256
                FROM artifact_multipart_transfers WHERE
                """ + IDENTITY)) {
            identity(select, 1, lease, ordinal);
            try (var row = select.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var original = new GenerationExecutionOwner(row.getString("execution_owner_id"),
                        row.getString("execution_owner_incarnation"), row.getLong("execution_owner_token"));
                if (row.getInt(9) != lease.attemptId() || row.getLong(10) != lease.ownerEpoch()
                        || !original.equals(GenerationExecutionOwner.from(lease.executionAnchor()))) {
                    throw new IllegalStateException("Multipart reservation differs from its originally issued attempt");
                }
                String version = row.getString(7);
                var completion = version == null ? Optional.<Completion>empty()
                        : Optional.of(new Completion(version, row.getString(8)));
                return Optional.of(new State(new Draft(ordinal, row.getString(2), row.getLong(3)), row.getString(1),
                        MultipartPhase.valueOf(row.getString(4)), Optional.ofNullable(row.getString(5)),
                        row.getInt(6), completion, readback(row)));
            }
        }
    }

    private static Optional<Verification> readback(ResultSet row) throws SQLException {
        String provider = row.getString("readback_provider");
        if (provider == null) return Optional.empty();
        return Optional.of(new Verification(new ExactObjectRevision(StorageType.valueOf(provider),
                row.getString("readback_scope_sha256"), row.getString("readback_object_key"),
                row.getString("version_id"), row.getLong("size_bytes")), row.getString("readback_sha256")));
    }

    static final String RECONCILIATION_REQUIRED =
            "Original multipart transfer requires reconciliation before another attempt";

    // The caller already holds the same page lock used by every journal mutation.
    // A new fence changes the staging URI. It cannot recover the original provider outcome.
    static boolean blocksReissue(Connection connection, PageRow page) throws SQLException {
        if (page.kind() != GenerationPageKind.RELATIONAL_PARTITION || page.attemptId() < 0) return false;
        try (var select = connection.prepareStatement("""
                SELECT 1 FROM artifact_multipart_transfers
                WHERE tenant_id=? AND job_id=? AND page_id=? AND phase NOT IN ('RESERVED', 'ABORTED')
                LIMIT 1
                """)) {
            select.setString(1, page.tenantId());
            select.setString(2, page.jobId());
            select.setString(3, page.pageId());
            try (var rows = select.executeQuery()) {
                return rows.next();
            }
        }
    }

    /**
     * The existing page-completion transaction already holds current job and
     * page locks and validated the original ordered output report. Consume
     * any private multipart evidence for that same attempt, never another.
     */
    static void requireVerifiedOutputs(Connection connection, PostgresGenerationJobStoreMappings.PageRow page,
            List<GenerationOutput> outputs, TabularOutputCohortContract cohort) throws SQLException {
        var required = new java.util.BitSet(outputs.size());
        for (var output : outputs) {
            if (cohort.requiresMultipart(output.sizeBytes())) required.set(output.ordinal());
        }
        try (var select = connection.prepareStatement("""
                SELECT object_ordinal,target_uri,content_sha256,size_bytes,phase,version_id,
                    readback_provider,readback_scope_sha256,readback_object_key,readback_sha256
                FROM artifact_multipart_transfers
                WHERE tenant_id=? AND job_id=? AND page_id=? AND fencing_token=?
                ORDER BY object_ordinal
                """)) {
            select.setString(1, page.tenantId());
            select.setString(2, page.jobId());
            select.setString(3, page.pageId());
            select.setLong(4, page.fencingToken());
            try (var rows = select.executeQuery()) {
                while (rows.next()) {
                    int ordinal = rows.getInt("object_ordinal");
                    var phase = MultipartPhase.valueOf(rows.getString("phase"));
                    if (phase == MultipartPhase.ABORTED && ordinal >= outputs.size()) continue;
                    var verified = readback(rows);
                    if (phase != MultipartPhase.COMPLETED || verified.isEmpty() || ordinal < 0
                            || ordinal >= outputs.size() || !required.get(ordinal)) {
                        throw new IllegalStateException("Multipart page has unresolved original output evidence");
                    }
                    var output = outputs.get(ordinal);
                    var expected = verified.orElseThrow();
                    if (output.ordinal() != ordinal || !output.opaqueUri().equals(rows.getString("target_uri"))
                            || !output.exactRevision().filter(expected.revision()::equals).isPresent()
                            || !Sha256Digests.equalSha256(rows.getString("content_sha256"), output.checksumSha256())
                            || !Sha256Digests.equalSha256(expected.observedSha256(), output.checksumSha256())) {
                        throw new IllegalStateException("Multipart page differs from its verified original output");
                    }
                    required.clear(ordinal);
                }
            }
        }
        if (!required.isEmpty()) {
            throw new IllegalStateException("Missing original multipart verification for output "
                    + required.nextSetBit(0));
        }
    }

    private static long reservedBytes(Connection connection, GenerationLease lease) throws SQLException {
        try (var select = connection.prepareStatement("""
                SELECT coalesce(sum(size_bytes),0) FROM artifact_multipart_transfers
                WHERE tenant_id=? AND job_id=? AND page_id=? AND fencing_token=?
                """)) {
            select.setString(1, lease.tenantId());
            select.setString(2, lease.jobId());
            select.setString(3, lease.pageId());
            select.setLong(4, lease.fencingToken());
            try (var row = select.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Multipart reservation sum is absent");
                return row.getLong(1);
            }
        }
    }

    private static Optional<Part> part(Connection connection, GenerationLease lease, int ordinal, int number)
            throws SQLException {
        try (var select = connection.prepareStatement(
                "SELECT size_bytes,etag FROM artifact_multipart_parts WHERE " + IDENTITY + " AND part_number=?")) {
            identity(select, 1, lease, ordinal);
            select.setInt(6, number);
            try (var row = select.executeQuery()) {
                return row.next() ? Optional.of(new Part(number, row.getLong(1), row.getString(2))) : Optional.empty();
            }
        }
    }

    private static void identity(PreparedStatement statement, int start, GenerationLease lease, int ordinal)
            throws SQLException {
        statement.setString(start, lease.tenantId());
        statement.setString(start + 1, lease.jobId());
        statement.setString(start + 2, lease.pageId());
        statement.setLong(start + 3, lease.fencingToken());
        statement.setInt(start + 4, ordinal);
    }

    private static void requirePhase(State state, MultipartPhase expected) {
        if (state.phase() != expected) throw new IllegalStateException("Multipart phase is " + state.phase());
    }

    private static void requireUpload(State state, String uploadId) {
        Objects.requireNonNull(uploadId);
        if (!state.uploadId().filter(uploadId::equals).isPresent()) {
            throw new IllegalStateException("Multipart ACK differs from original upload");
        }
    }

    /** A lost PostgreSQL COMMIT reply must not cause another provider operation or journal mutation. */
    private State acknowledge(GenerationLease lease, int ordinal, Instant now, Optional<Part> originalPart,
            JournalWork<State> mutation) {
        var recorded = new AtomicReference<State>();
        try {
            return current(lease, now, (connection, context) -> {
                State result = mutation.execute(connection, context);
                recorded.set(result);
                return result;
            });
        } catch (GenerationStorageException uncertain) {
            State expected = recorded.get();
            if (expected == null || Thread.currentThread().isInterrupted()
                    || !(uncertain.getCause() instanceof SQLException sql) || !ambiguous(sql.getSQLState())) {
                throw uncertain;
            }
            // Reacquire job, page and authority locks on a new connection. Never infer a part's ETag
            // from the cursor count, even when every field of the transfer itself matches.
            Instant observedAt = Instant.now();
            return current(lease, observedAt.isAfter(now) ? observedAt : now, (connection, context) -> {
                var observed = requireState(connection, lease, ordinal);
                if (!expected.equals(observed)) throw uncertain;
                if (originalPart.isPresent() && !originalPart.equals(
                        part(connection, lease, ordinal, originalPart.orElseThrow().number()))) {
                    throw uncertain;
                }
                if (!Instant.now().isBefore(lease.expiresAt())) {
                    throw new IllegalStateException("Multipart receipt observation outlived its original lease");
                }
                return observed;
            });
        }
    }

    private static boolean ambiguous(String state) {
        return "08006".equals(state) || "08007".equals(state) || "40003".equals(state);
    }

    private <T> T current(GenerationLease lease, Instant now, JournalWork<T> work) {
        Objects.requireNonNull(lease);
        Objects.requireNonNull(now);
        return inTransaction("record original generation multipart evidence", connection -> {
            var current = PostgresCurrentGenerationAuthority.resolve(authority, executionFence, connection,
                    lease.tenantId(), lease.jobId(), GenerationExecutionOwner.from(lease.executionAnchor()));
            var job = findJob(connection, lease.tenantId(), lease.jobId(), true).orElseThrow();
            var page = PostgresGenerationPageSelection.findPage(
                    connection, lease.tenantId(), lease.jobId(), lease.pageId(), true).orElseThrow();
            PostgresGenerationStageExecutionStore.requireIssuedLease(page, lease, now);
            if (job.state() != GenerationJobState.RUNNING || lease.kind() != GenerationPageKind.RELATIONAL_PARTITION) {
                throw new IllegalStateException("Multipart journal requires an issued ordered tabular generation page");
            }
            var stage = current.dispatchSpec().stageGraph().requireStage(lease.stageId());
            var contract = TabularOutputCohortContract.fromFrozenStage(stage, job.artifactId(),
                    job.stagingGeneration(), job.sourceId(), job.sourceSnapshot()).orElseThrow();
            contract.requireJob(job);
            return work.execute(connection, new Current(job, contract, current.dispatchSpec().maxSpillBytes()));
        });
    }

    private static String target(GenerationJob job, GenerationLease lease, Draft draft) {
        // Same physical layout as Native ArtifactBuildOperator and ArtifactObjectDraft.
        String staging = job.stagingUri().endsWith("/") ? job.stagingUri() : job.stagingUri() + "/";
        String attempt = Sha256Digests.sha256Hex(
                (lease.pageId() + ":" + lease.fencingToken()).getBytes(StandardCharsets.UTF_8));
        String target = staging + "attempt-" + attempt + "/chunk-" + draft.ordinal()
                + "/TABULAR_DATA-" + draft.sha256() + ".bin";
        if (target.length() > MAX_TARGET_URI_LENGTH) {
            throw new IllegalArgumentException("Multipart target exceeds URI limit");
        }
        return target;
    }

    private record Current(GenerationJob job, TabularOutputCohortContract contract, long maxSpillBytes) {}

    @FunctionalInterface
    private interface JournalWork<T> {
        T execute(Connection connection, Current context) throws SQLException;
    }
}
