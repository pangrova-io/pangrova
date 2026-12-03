package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.TableMetadata;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor.CompactionSummary;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;

/** Stages a private SDK REPLACE using only the original parent and the admitted run's reserved FileIO. */
final class IcebergCompactionCandidate {
    record Candidate(String parentUri, String metadataUri, IcebergCatalogPublication.Evidence evidence,
            Map<String, CatalogObjectMembership.Receipt> inventory, CompactionSummary summary,
            IcebergCompactionTerminalEvidence terminalEvidence) {
        Candidate {
            inventory = Map.copyOf(inventory);
        }
    }

    private IcebergCompactionCandidate() {}

    static Optional<Candidate> stage(IcebergCompactionAdmission admission, IcebergReservedFileIO io)
            throws IOException {
        var plan = admission.plan();
        var run = admission.run();
        String parentUri = admission.parent().metadataUri();
        var statistics = new IcebergCompactionStatistics();
        var base = IcebergCompactionParent.verifyStage(admission, io, statistics::original);
        String candidateUri = IcebergWriteCandidate.candidateUri(plan, base);
        CompactionSummary fresh = null;
        if (!io.hasVerified(candidateUri)) {
            var table = new BaseTable(new IcebergWriteCandidate.CandidateOperations(io, base, candidateUri),
                    plan.qualifiedTable());
            fresh = IcebergCompactionExecutor.compact(table,
                    IcebergCompactionExecutor.DEFAULT_TARGET_FILE_SIZE_BYTES, run.runId());
            if (fresh.filesCompacted() == 0) {
                io.freeze();
                return Optional.empty();
            }
        }
        var candidate = IcebergPublicationMetadata.read(io, candidateUri);
        requireCandidate(run, base, candidate);
        var selected = new java.util.TreeMap<String, CatalogObjectMembership.Required>(Utf8Order::compareUnsigned);
        IcebergPublicationProof.verifyClosure(candidate, io,
                row -> IcebergPublicationProof.add(selected, row), statistics::candidate);
        var summary = statistics.summary();
        if (fresh != null && !fresh.equals(summary)) {
            throw new IllegalStateException("Iceberg compaction result differs from exact snapshot accounting");
        }
        var inventory = io.freeze();
        var evidence = IcebergPublicationProof.evidence(plan, candidate, selected, inventory);
        var terminalEvidence = IcebergCompactionTerminalEvidence.fromCandidate(admission, evidence,
                IcebergReadBinder.currentVersion(candidate).token());
        return Optional.of(new Candidate(parentUri, candidateUri, evidence, inventory, summary, terminalEvidence));
    }

    private static void requireCandidate(ConnectorMaintenanceRun run, TableMetadata base, TableMetadata next) {
        IcebergPublicationProof.requireUnchangedHistory(base, next);
        var parent = base.currentSnapshot();
        var snapshot = next.currentSnapshot();
        var log = next.previousFiles();
        if (!next.uuid().equals(base.uuid()) || !next.location().equals(base.location()) || snapshot == null
                || !Long.valueOf(parent.snapshotId()).equals(snapshot.parentId())
                || snapshot.sequenceNumber() != Math.addExact(base.lastSequenceNumber(), 1)
                || next.lastSequenceNumber() != snapshot.sequenceNumber() || log.isEmpty()
                || !log.get(log.size() - 1).file().equals(base.metadataFileLocation())
                || !DataOperations.REPLACE.equals(snapshot.operation())
                || !run.runId().toString().equals(snapshot.summary().get(IcebergCompactionExecutor.COMPACTION_RUN))) {
            throw new IllegalStateException("Iceberg compaction candidate differs from its run or original parent");
        }
    }
}
