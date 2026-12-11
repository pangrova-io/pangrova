package org.pangrova.persistence.catalog.postgresql.source;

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

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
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
            var slot = JdbcPaimonStagedObjects.adopt(c, plan, worker.event(), worker.receipt().object());
            result.add(new PaimonAppendAuthority.IssuedObject(slot, worker.receipt()));
        }
        return List.copyOf(result);
    }

    /** Every original winner must be independently verified AND actually included in the prepared closure. */
    static void requireVerified(Connection c, WriteCommitEntry intent, PaimonCatalogProposal proposal)
            throws SQLException {
        if (intent.fragments().stream().noneMatch(JdbcPaimonWorkerReceipts::issuedEnvelope)) return;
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
        if (intent.fragments().stream().anyMatch(PaimonFixedWorkerWriteReceipt::isEnvelope)) {
            for (var worker : originalFixedWorkers(c, intent, plan)) {
                for (var bucket : worker.receipt().results()) {
                    for (var output : bucket.outputs()) {
                        int slot = bucket.bucket() * worker.allocation().slotsPerBucket() + output.ordinal();
                        JdbcPaimonStagedObjects.requireVerifiedFixed(c, plan, worker.event(), slot, output.object());
                    }
                }
            }
            return;
        }
        for (var worker : originalWorkers(c, intent, plan)) {
            JdbcPaimonStagedObjects.requireVerifiedAdopted(c, plan, worker.event(), worker.receipt().object());
        }
    }

    private static boolean issuedEnvelope(byte[] bytes) {
        return PaimonWorkerWriteReceipt.isEnvelope(bytes) || PaimonFixedWorkerWriteReceipt.isEnvelope(bytes);
    }

    /** Same exact FINISHED original winner and retained parent, but no physical output is admissible. */
    static void requireEmptyMutation(Connection c, WriteCommitEntry intent, PaimonStagedObject.Plan plan)
            throws SQLException {
        var workers = originalFixedWorkers(c, intent, plan);
        if (!java.util.List.of("DELETE", "MERGE").contains(intent.writeMode()) || workers.size() != 1
                || !workers.get(0).receipt().emptyMutation()) {
            throw new IllegalArgumentException("No exact original zero-row Paimon DELETE receipt");
        }
        requireNoDeletePublication(c, intent);
    }

    private static void requireNoDeletePublication(Connection c, WriteCommitEntry intent) throws SQLException {
        try (var query = c.prepareStatement("SELECT EXISTS "
                + "(SELECT 1 FROM paimon_catalog_preparations WHERE fingerprint=?)"
                + " OR EXISTS (SELECT 1 FROM paimon_reserved_append_objects WHERE fingerprint=?)")) {
            query.setString(1, intent.commitFingerprint());
            query.setString(2, intent.commitFingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getBoolean(1)) {
                    throw new IllegalStateException("Zero-effect original DELETE already has physical preparation");
                }
            }
        }
    }

    static List<PaimonAppendAuthority.IssuedFixedBatch> adoptFixed(Connection c, WriteCommitEntry intent,
            PaimonStagedObject.Plan plan) throws SQLException {
        var batches = new ArrayList<PaimonAppendAuthority.IssuedFixedBatch>();
        for (var worker : originalFixedWorkers(c, intent, plan)) {
            var objects = new ArrayList<PaimonStagedObject>();
            for (var bucket : worker.receipt().results()) {
                for (var output : bucket.outputs()) {
                    int slot = bucket.bucket() * worker.allocation().slotsPerBucket() + output.ordinal();
                    objects.add(JdbcPaimonStagedObjects.adoptFixed(c, plan, worker.event(), slot, output.object()));
                }
            }
            batches.add(new PaimonAppendAuthority.IssuedFixedBatch(worker.receipt(), objects));
        }
        return List.copyOf(batches);
    }

    private record FixedWorker(UUID event, PaimonFixedIssuedOutputs allocation,
            PaimonFixedWorkerWriteReceipt receipt) {}

    private static List<FixedWorker> originalFixedWorkers(Connection c, WriteCommitEntry intent,
            PaimonStagedObject.Plan plan) throws SQLException {
        var fragments = recognizedOriginal(intent, PaimonFixedWorkerWriteReceipt::isEnvelope);
        String handle = OriginalSdkWriteIssuance.originalOutputHandleSha256(intent.writeOutputBinding());
        var root = plan.root();
        var seed = JdbcPaimonInitialSchemas.head(c, root.deployment(), root.tenant(), root.tableUuid(), false).seed();
        String parent = plan.parentSnapshot() == 0 ? null : JdbcPaimonAcceptedRequests.requirePublication(
                c, root, plan.parentRevision(), plan.parentSnapshot()).fingerprint();
        var workers = new ArrayList<FixedWorker>();
        var tasks = new HashSet<String>();
        var uris = new HashSet<String>();
        for (byte[] wire : fragments) {
            var receipt = PaimonFixedWorkerWriteReceipt.decode(wire);
            var allocation = receipt.restoreAllocation(plan, handle);
            if (!matchesMode(intent.writeMode(), allocation.mode())
                    || !allocation.seedSha256().equals(seed.sha256())
                    || !intent.queryId().equals(allocation.executionId())
                    || !allocation.matchesOriginalOwner(intent.ownerId(), intent.ownerIncarnation(),
                            intent.executionFencingToken()) || !tasks.add(allocation.taskId())
                    || !allocation.uris().stream().allMatch(uris::add)) {
                throw new IllegalArgumentException("Fixed Paimon Worker winners differ from their original owners");
            }
            UUID event = JdbcOriginalWorkerIssuance.requireEvent(c, allocation);
            if (parent != null) requireParentRoot(c, event, allocation.original(), parent);
            workers.add(new FixedWorker(event, allocation, receipt));
        }
        return List.copyOf(workers);
    }

    private static boolean matchesMode(String original, PaimonFixedIssuedOutputs.Mode mode) {
        return switch (mode) {
            case APPEND, PRIMARY_KEY_INSERT -> "INSERT".equals(original);
            case PRIMARY_KEY_DELETE -> "DELETE".equals(original);
            case PRIMARY_KEY_MERGE -> "MERGE".equals(original);
        };
    }

    private record Worker(UUID event, PaimonWorkerWriteReceipt receipt) {}

    private static List<Worker> originalWorkers(Connection c, WriteCommitEntry intent, PaimonStagedObject.Plan plan)
            throws SQLException {
        var fragments = recognizedOriginal(intent, PaimonWorkerWriteReceipt::isEnvelope);
        String originalHandle = OriginalSdkWriteIssuance.originalOutputHandleSha256(intent.writeOutputBinding());
        String parent = plan.parentSnapshot() == 0 ? null : JdbcPaimonAcceptedRequests.requirePublication(
                c, plan.root(), plan.parentRevision(), plan.parentSnapshot()).fingerprint();
        var result = new ArrayList<Worker>(fragments.size());
        var tasks = new HashSet<String>();
        var uris = new HashSet<String>();
        for (byte[] bytes : fragments) {
            var receipt = PaimonWorkerWriteReceipt.decode(bytes);
            var allocation = receipt.restoreAllocation(plan, originalHandle);
            if (!intent.queryId().equals(allocation.executionId())
                    || !allocation.matchesOriginalOwner(intent.ownerId(), intent.ownerIncarnation(),
                            intent.executionFencingToken())
                    || !tasks.add(allocation.taskId()) || !uris.add(allocation.uri())) {
                throw new IllegalArgumentException("Paimon original Worker winners differ from their elected owners");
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
