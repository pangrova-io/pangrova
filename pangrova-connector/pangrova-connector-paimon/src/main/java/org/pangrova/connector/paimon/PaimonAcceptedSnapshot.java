package org.pangrova.connector.paimon;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import org.apache.paimon.Snapshot;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

/** Decodes accepted snapshot metadata by catalog receipt, never by a filesystem path or a mutable head. */
final class PaimonAcceptedSnapshot {
    private PaimonAcceptedSnapshot() {}

    static Snapshot require(PaimonAcceptedRequest accepted) {
        var proposal = accepted.original();
        return require(accepted, proposal.requestWire());
    }

    static Snapshot require(PaimonAcceptedRequest accepted, byte[] originalWire) {
        var snapshot = require(accepted.accepted(), originalWire);
        PaimonSnapshotCommitPolicy.requireAcceptedSdkIdentity(snapshot, accepted.kind());
        var proposal = accepted.original();
        if (!PaimonSnapshotCommitPolicy.attests(PaimonSnapshotCommitPolicy.originalParent(proposal),
                proposal, snapshot)) {
            throw new IllegalArgumentException("Accepted Paimon snapshot differs from its parent or members");
        }
        PaimonSnapshotCommitPolicy.markedCompactionHistory(snapshot);
        return snapshot;
    }

    static Snapshot require(PaimonRetainedPublication publication, byte[] requestWire) {
        if (requestWire.length == 0 || requestWire.length > PaimonCatalogProposal.MAX_WIRE_BYTES) {
            throw new IllegalArgumentException("Invalid retained SDK request size");
        }
        CommitTableRequest request;
        try {
            request = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.readValue(requestWire, CommitTableRequest.class);
            var canonical = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.writer()
                    .with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsBytes(request);
            if (!Arrays.equals(canonical, requestWire)) {
                throw new IllegalArgumentException("Noncanonical retained SDK request");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot decode accepted Paimon SDK receipt", failure);
        }
        var root = publication.root();
        var snapshot = request.getSnapshot();
        if (!publication.requestSha256().equals(PaimonSnapshotCommitPolicy.requestDigest(request))
                || !root.tableUuid().toString().equals(request.getTableId())
                || snapshot == null || snapshot.id() != publication.snapshot()
                || snapshot.schemaId() != root.schemaId() || !publication.fingerprint().equals(snapshot.commitUser())) {
            throw new IllegalStateException("SDK request differs from the accepted Paimon publication");
        }
        return snapshot;
    }
}
