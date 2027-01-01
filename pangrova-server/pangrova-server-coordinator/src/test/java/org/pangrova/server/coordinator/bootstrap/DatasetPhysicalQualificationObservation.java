package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest.Header;
import org.pangrova.metastore.client.TrainingDatasetClient;

import java.util.Optional;

/** Test-process bridge: only an exact retained physical read can disclose this business header. */
public final class DatasetPhysicalQualificationObservation {
    private DatasetPhysicalQualificationObservation() {}

    public static Optional<Header> header(TrainingDatasetClient.Observed current, TrainingDatasetClient.Key key,
            String principal, String source, String logicalManifestSha256) {
        if (!current.physicalReadAuthorized() || current.retired()) {
            throw new SecurityException("Physical qualification requires a live retained read");
        }
        return sealedHeader(current.row(), key, principal, source, logicalManifestSha256);
    }

    /** Pure decoder for canonical bytes already obtained by a private, positively authorized physical read. */
    public static Optional<Header> sealedHeader(TrainingDatasetClient.Row row, TrainingDatasetClient.Key key,
            String principal, String source, String logicalManifestSha256) {
        if (!row.key().equals(key) || !row.principal().equals(principal)
                || row.holds().stream().noneMatch(hold ->
                        hold.source().equals(source) && hold.phase() == TrainingDatasetClient.Phase.PINNED)) {
            throw new SecurityException("Physical qualification is not owned by the original source and principal");
        }
        var logical = MetaTrainingDatasets.Document.decode(row);
        var ledger = DatasetLedger.decode(row);
        if (ledger.phase != DatasetLedger.Phase.SNAPSHOT || ledger.snapshot == null
                || !ledger.snapshot.manifestSha256().equals(logicalManifestSha256)) {
            throw new IllegalStateException("Logical Dataset differs from the requested publication");
        }
        var receipt = ledger.physical;
        if (receipt == null || receipt.state() != MetaDatasetPhysicalReceipt.State.SEALED) return Optional.empty();
        receipt.committed(logical.definition().key());
        var header = receipt.root().header();
        if (!logicalManifestSha256.equals(header.logicalManifestSha256())) {
            throw new IllegalStateException("Physical Dataset refers to another logical publication");
        }
        return Optional.of(header);
    }
}
