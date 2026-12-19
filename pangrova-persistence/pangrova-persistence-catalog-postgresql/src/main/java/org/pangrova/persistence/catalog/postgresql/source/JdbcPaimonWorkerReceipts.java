package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.protocol.catalog.OriginalSdkWriteIssuance;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** The elected original SDK Worker envelope is adopted into the existing V183 physical authority. */
final class JdbcPaimonWorkerReceipts {
    private static final int MAX_WINNERS = 32768;
    private static final long MAX_FRAGMENT_BYTES = 64L * 1024 * 1024;

    private JdbcPaimonWorkerReceipts() {}

    static void requireUnissuedRows(WriteCommitEntry intent) {
        if (intent.fragments().stream().anyMatch(JdbcPaimonWorkerReceipts::issuedEnvelope)) {
            throw new IllegalStateException("Original issued Paimon winners must be adopted, not rewritten as rows");
        }
    }

    static List<PaimonAppendAuthority.IssuedObject> adopt(Connection c, WriteCommitEntry intent,
            PaimonStagedObject.Plan plan) throws SQLException {
        var result = new ArrayList<PaimonAppendAuthority.IssuedObject>();
        for (var worker : originalWorkers(c, intent, plan)) {
            if (worker.receipt().isEmpty()) {
                requireNoOutput(c, worker.event());
                continue;
            }
            var receipt = worker.receipt().orElseThrow();
            var slot = JdbcPaimonStagedObjects.adopt(c, plan, worker.event(), receipt.object());
            result.add(new PaimonAppendAuthority.IssuedObject(slot, receipt));
        }
        if (result.isEmpty()) throw new IllegalStateException("Empty original APPEND cannot prepare a snapshot");
        return List.copyOf(result);
    }

    /** Every original winner must be independently verified AND actually included in the prepared closure. */
    static void requireVerified(Connection c, WriteCommitEntry intent, PaimonCatalogProposal proposal)
            throws SQLException {
        if (intent.fragments().stream().noneMatch(JdbcPaimonWorkerReceipts::issuedEnvelope)) return;
        if (intent.fragments().stream().allMatch(PaimonEmptyAppendReceipt::isEnvelope)) {
            throw new IllegalStateException("Empty original APPEND cannot publish a snapshot");
        }
        PaimonStagedObject.Plan plan;
        try (var read = c.prepareStatement("SELECT * FROM paimon_catalog_heads WHERE table_uuid=? AND branch=?")) {
            read.setObject(1, proposal.tableUuid());
            read.setString(2, proposal.branch());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original Paimon table unavailable");
                plan = new PaimonStagedObject.Plan(JdbcPaimonAcceptedRequests.root(row), proposal.parentRevision(),
                        proposal.parentSnapshot(), proposal.fingerprint());
            }
        }
        if (intent.fragments().stream().anyMatch(JdbcPaimonWorkerReceipts::fixedEnvelope)) {
            for (var worker : originalFixedWorkers(c, intent, plan)) {
                if (worker.receipt().isEmpty()) {
                    requireNoOutput(c, worker.event());
                    continue;
                }
                for (var bucket : worker.receipt().orElseThrow().results()) {
                    for (var output : bucket.outputs()) {
                        int slot = bucket.bucket() * worker.allocation().slotsPerBucket() + output.ordinal();
                        JdbcPaimonStagedObjects.requireVerifiedFixed(c, plan, worker.event(), slot, output.object());
                    }
                }
            }
            return;
        }
        for (var worker : originalWorkers(c, intent, plan)) {
            if (worker.receipt().isEmpty()) requireNoOutput(c, worker.event());
            else JdbcPaimonStagedObjects.requireVerifiedAdopted(c, plan, worker.event(),
                    worker.receipt().orElseThrow().object());
        }
    }

    private static boolean issuedEnvelope(byte[] bytes) {
        return PaimonWorkerWriteReceipt.isEnvelope(bytes) || PaimonFixedWorkerWriteReceipt.isEnvelope(bytes)
                || PaimonEmptyAppendReceipt.isEnvelope(bytes);
    }

    private static boolean fixedEnvelope(byte[] bytes) {
        return PaimonFixedWorkerWriteReceipt.isEnvelope(bytes)
                || PaimonEmptyAppendReceipt.isEnvelope(bytes) && PaimonEmptyAppendReceipt.decode(bytes).fixed();
    }

    private static boolean singleEnvelope(byte[] bytes) {
        return PaimonWorkerWriteReceipt.isEnvelope(bytes)
                || PaimonEmptyAppendReceipt.isEnvelope(bytes) && !PaimonEmptyAppendReceipt.decode(bytes).fixed();
    }

    /** Same exact FINISHED original APPEND winners and parent, with no actual provider outputs. */
    static void requireEmptyAppend(Connection c, WriteCommitEntry intent, PaimonStagedObject.Plan plan)
            throws SQLException {
        var fragments = intent.fragments();
        if (!"INSERT".equals(intent.writeMode()) || fragments.isEmpty()
                || !fragments.stream().allMatch(PaimonEmptyAppendReceipt::isEnvelope)) {
            throw new IllegalArgumentException("Original empty APPEND requires every elected zero-row receipt");
        }
        if (PaimonEmptyAppendReceipt.decode(fragments.get(0)).fixed()) {
            for (var worker : originalFixedWorkers(c, intent, plan)) requireNoOutput(c, worker.event());
        } else {
            for (var worker : originalWorkers(c, intent, plan)) requireNoOutput(c, worker.event());
        }
        requireNoPublication(c, intent);
    }

    private static void requireNoOutput(Connection c, UUID event) throws SQLException {
        try (var query = c.prepareStatement(
                "SELECT 1 FROM paimon_reserved_append_objects WHERE issued_event=? LIMIT 1")) {
            query.setObject(1, event);
            try (var rows = query.executeQuery()) {
                if (rows.next()) {
                    throw new IllegalStateException("Zero-row Paimon writer has a retained physical output");
                }
            }
        }
    }

    /** Same exact FINISHED original winner and retained parent, but no physical output is admissible. */
    static void requireEmptyMutation(Connection c, WriteCommitEntry intent, PaimonStagedObject.Plan plan)
            throws SQLException {
        var workers = originalFixedWorkers(c, intent, plan);
        if (!java.util.List.of("DELETE", "MERGE").contains(intent.writeMode()) || workers.size() != 1
                || workers.get(0).receipt().isEmpty() || !workers.get(0).receipt().orElseThrow().emptyMutation()) {
            throw new IllegalArgumentException("No exact original zero-row Paimon DELETE receipt");
        }
        requireNoPublication(c, intent);
    }

    private static void requireNoPublication(Connection c, WriteCommitEntry intent) throws SQLException {
        try (var query = c.prepareStatement("SELECT EXISTS "
                + "(SELECT 1 FROM paimon_catalog_preparations WHERE fingerprint=?)"
                + " OR EXISTS (SELECT 1 FROM paimon_reserved_append_objects WHERE fingerprint=?)")) {
            query.setString(1, intent.commitFingerprint());
            query.setString(2, intent.commitFingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getBoolean(1)) {
                    throw new IllegalStateException(
                            "Zero-effect original Paimon write already has physical preparation");
                }
            }
        }
    }

    static List<PaimonAppendAuthority.IssuedFixedBatch> adoptFixed(Connection c, WriteCommitEntry intent,
            PaimonStagedObject.Plan plan) throws SQLException {
        var batches = new ArrayList<PaimonAppendAuthority.IssuedFixedBatch>();
        for (var worker : originalFixedWorkers(c, intent, plan)) {
            if (worker.receipt().isEmpty()) {
                requireNoOutput(c, worker.event());
                continue;
            }
            var receipt = worker.receipt().orElseThrow();
            var objects = new ArrayList<PaimonStagedObject>();
            for (var bucket : receipt.results()) {
                for (var output : bucket.outputs()) {
                    int slot = bucket.bucket() * worker.allocation().slotsPerBucket() + output.ordinal();
                    objects.add(JdbcPaimonStagedObjects.adoptFixed(c, plan, worker.event(), slot, output.object()));
                }
            }
            batches.add(new PaimonAppendAuthority.IssuedFixedBatch(receipt, objects));
        }
        if (batches.isEmpty()) throw new IllegalStateException("Empty original fixed APPEND cannot prepare a snapshot");
        return List.copyOf(batches);
    }

    private record FixedWorker(UUID event, PaimonFixedIssuedOutputs allocation,
            Optional<PaimonFixedWorkerWriteReceipt> receipt) {}

    private static List<FixedWorker> originalFixedWorkers(Connection c, WriteCommitEntry intent,
            PaimonStagedObject.Plan plan) throws SQLException {
        var fragments = recognizedOriginal(intent, JdbcPaimonWorkerReceipts::fixedEnvelope);
        String handle = OriginalSdkWriteIssuance.originalOutputHandleSha256(intent.writeOutputBinding());
        var root = plan.root();
        var seed = JdbcPaimonInitialSchemas.head(c, root.deployment(), root.tenant(), root.tableUuid(), false).seed();
        String parent = plan.parentSnapshot() == 0 ? null : JdbcPaimonAcceptedRequests.requirePublication(
                c, root, plan.parentRevision(), plan.parentSnapshot()).fingerprint();
        var workers = new ArrayList<FixedWorker>();
        var tasks = new HashSet<String>();
        var uris = new HashSet<String>();
        var partitions = new HashSet<String>();
        for (byte[] wire : fragments) {
            var receipt = Optional.<PaimonFixedWorkerWriteReceipt>empty();
            PaimonFixedIssuedOutputs allocation;
            if (PaimonEmptyAppendReceipt.isEnvelope(wire)) {
                allocation = PaimonEmptyAppendReceipt.decode(wire).restoreFixed(plan, handle);
            } else {
                var data = PaimonFixedWorkerWriteReceipt.decode(wire);
                allocation = data.restoreAllocation(plan, handle);
                receipt = Optional.of(data);
            }
            if (!matchesMode(intent.writeMode(), allocation.mode())
                    || (allocation.requiresExclusiveWriter() && fragments.size() != 1)
                    || !allocation.seedSha256().equals(seed.sha256())
                    || !intent.queryId().equals(allocation.executionId())
                    || !allocation.matchesOriginalOwner(intent.ownerId(), intent.ownerIncarnation(),
                            intent.executionFencingToken()) || !tasks.add(allocation.taskId())
                    || !allocation.uris().stream().allMatch(uris::add)) {
                throw new IllegalArgumentException("Fixed Paimon Worker winners differ from their original owners");
            }
            var attempt = allocation.original().seal().getAttempt();
            if ("INSERT".equals(intent.writeMode())
                    && !partitions.add(attempt.getStageId() + ":" + attempt.getPartitionId())) {
                throw new IllegalArgumentException("Original Paimon APPEND repeats an elected partition");
            }
            UUID event = JdbcOriginalWorkerIssuance.requireEvent(c, allocation);
            if (parent != null) requireParentRoot(c, event, allocation.original(), parent);
            workers.add(new FixedWorker(event, allocation, receipt));
        }
        return List.copyOf(workers);
    }

    private static boolean matchesMode(String original, PaimonFixedWriteMode mode) {
        return switch (mode) {
            case APPEND, PRIMARY_KEY_INSERT -> "INSERT".equals(original);
            case PRIMARY_KEY_DELETE -> "DELETE".equals(original);
            case PRIMARY_KEY_MERGE -> "MERGE".equals(original);
        };
    }

    private record Worker(UUID event, Optional<PaimonWorkerWriteReceipt> receipt) {}

    private static List<Worker> originalWorkers(Connection c, WriteCommitEntry intent, PaimonStagedObject.Plan plan)
            throws SQLException {
        var fragments = recognizedOriginal(intent, JdbcPaimonWorkerReceipts::singleEnvelope);
        String originalHandle = OriginalSdkWriteIssuance.originalOutputHandleSha256(intent.writeOutputBinding());
        String parent = plan.parentSnapshot() == 0 ? null : JdbcPaimonAcceptedRequests.requirePublication(
                c, plan.root(), plan.parentRevision(), plan.parentSnapshot()).fingerprint();
        var result = new ArrayList<Worker>(fragments.size());
        var tasks = new HashSet<String>();
        var uris = new HashSet<String>();
        var partitions = new HashSet<String>();
        for (byte[] bytes : fragments) {
            var receipt = Optional.<PaimonWorkerWriteReceipt>empty();
            PaimonIssuedWrite allocation;
            if (PaimonEmptyAppendReceipt.isEnvelope(bytes)) {
                allocation = PaimonEmptyAppendReceipt.decode(bytes).restoreSingle(plan, originalHandle);
            } else {
                var data = PaimonWorkerWriteReceipt.decode(bytes);
                allocation = data.restoreAllocation(plan, originalHandle);
                receipt = Optional.of(data);
            }
            if (!intent.queryId().equals(allocation.executionId())
                    || !allocation.matchesOriginalOwner(intent.ownerId(), intent.ownerIncarnation(),
                            intent.executionFencingToken())
                    || !tasks.add(allocation.taskId()) || !uris.add(allocation.uri())) {
                throw new IllegalArgumentException("Paimon original Worker winners differ from their elected owners");
            }
            var attempt = allocation.seal().getAttempt();
            if ("INSERT".equals(intent.writeMode())
                    && !partitions.add(attempt.getStageId() + ":" + attempt.getPartitionId())) {
                throw new IllegalArgumentException("Original Paimon APPEND repeats an elected partition");
            }
            UUID event = JdbcOriginalWorkerIssuance.requireEvent(c, allocation);
            if (parent != null) requireParentRoot(c, event, allocation, parent);
            result.add(new Worker(event, receipt));
        }
        return List.copyOf(result);
    }

    /** Positive writes must prove the original task retained its exact accepted parent, even after retirement. */
    private static void requireParentRoot(Connection c, UUID event, PaimonIssuedWrite allocation, String fingerprint)
            throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT owner_incarnation,owner_fencing_token FROM managed_source_task_read_roots
                WHERE issuance_event_id=? AND source_format='PAIMON' AND fingerprint=?
                  AND execution_id=? AND task_id=? AND attempt_sha256=?
                """)) {
            query.setObject(1, event);
            query.setString(2, fingerprint);
            query.setString(3, allocation.executionId());
            query.setString(4, allocation.taskId());
            query.setString(5, allocation.attemptSha256());
            try (var row = query.executeQuery()) {
                if (!row.next() || !allocation.matchesOriginalOwner(allocation.originalOwnerId(),
                        row.getString("owner_incarnation"), row.getLong("owner_fencing_token")) || row.next()) {
                    throw new IllegalStateException("Original Paimon Worker has no exact retained parent root");
                }
            }
        }
    }

    private static List<byte[]> recognizedOriginal(WriteCommitEntry intent,
            java.util.function.Predicate<byte[]> receiptType) {
        var fragments = intent.fragments();
        if (!java.util.List.of("INSERT", "DELETE", "MERGE").contains(intent.writeMode())
                || (!"INSERT".equals(intent.writeMode()) && (intent.baseSnapshotId() <= 0 || fragments.size() != 1
                        || !PaimonFixedWorkerWriteReceipt.isEnvelope(fragments.get(0))))
                || intent.copyFile() != null || intent.cdcSource() != null
                || fragments.isEmpty() || fragments.size() > MAX_WINNERS) {
            throw new IllegalArgumentException("Paimon Worker adoption requires ordinary bounded append winners");
        }
        long bytes = 0;
        for (var fragment : fragments) {
            bytes = Math.addExact(bytes, fragment.length);
            if (bytes > MAX_FRAGMENT_BYTES || !receiptType.test(fragment)) {
                throw new IllegalArgumentException("Paimon Worker adoption requires all exact original receipts");
            }
        }
        var actual = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(intent.queryId(),
                intent.tenantId(), intent.catalogName(), intent.tableName(), intent.writeMode(),
                intent.baseSnapshotId(), intent.writeOutputBinding(), intent.principal(),
                intent.authorizationReceipt(), intent.copyFile(), intent.cdcSource()), fragments);
        if (!Sha256Digests.equalSha256(actual, intent.commitFingerprint())) {
            throw new IllegalArgumentException("Paimon Worker receipts differ from the elected original fingerprint");
        }
        return fragments;
    }
}
