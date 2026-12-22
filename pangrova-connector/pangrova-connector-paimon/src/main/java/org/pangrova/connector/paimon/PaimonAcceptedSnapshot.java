package org.pangrova.connector.paimon;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Map;
import com.google.protobuf.ByteString;
import org.apache.paimon.Snapshot;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.PaimonAcceptedSnapshotMetadata;
import org.pangrova.protocol.v2.SystemTableSplitDetail;

/** Decodes accepted snapshot metadata by catalog receipt, never by a filesystem path or a mutable head. */
final class PaimonAcceptedSnapshot {
    private PaimonAcceptedSnapshot() {}

    /** One exact receipt for a private Native task. This does not enumerate a public history relation. */
    static DataSplit metadataSplit(PaimonAcceptedRequest accepted, SourceCatalogDeclaration declaration) {
        var publication = accepted.accepted();
        var root = publication.root();
        var binding = PaimonRetainedNativeSplit.catalog(root, declaration);
        var snapshot = require(accepted);
        byte[] payload;
        try {
            payload = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.writer()
                    .with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsBytes(snapshot);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode accepted Paimon snapshot metadata", failure);
        }
        if (payload.length == 0 || payload.length > PaimonCatalogProposal.MAX_WIRE_BYTES) {
            throw new IllegalArgumentException("Accepted Paimon snapshot metadata exceeds its wire bound");
        }
        var locator = "paimon-receipt:" + Sha256Digests.sha256Hex(payload);
        var source = new QualifiedTableName(root.deployment().catalog(), root.schema(), root.table() + "$snapshots");
        var metadata = PaimonAcceptedSnapshotMetadata.newBuilder().setTableRoot(root.scope().tableRoot())
                .setTenantId(root.tenant()).setPublicationRevision(publication.revision().toString())
                .setPublicationFingerprint(publication.fingerprint()).setSnapshotJson(ByteString.copyFrom(payload));
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_METADATA_JSON)
                .setSystemTable(SystemTableSplitDetail.newBuilder()
                        .setKind(SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_SNAPSHOT)
                        .setSnapshotId(publication.snapshot()).setSchemaId(root.schemaId())
                        .setObjectSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(payload)))
                        .setPaimonAcceptedSnapshot(metadata)).build();
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("paimon",
                source.toString(), publication.reference().readIdentity(), locator, locator, 0, payload.length,
                Map.of(), detail)).toBuilder().setCatalog(binding).build();
    }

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
