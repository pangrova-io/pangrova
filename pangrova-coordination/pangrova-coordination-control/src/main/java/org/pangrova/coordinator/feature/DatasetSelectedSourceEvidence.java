package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.enums.ConnectorFormat;
import java.util.Locale;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordinator.generation.ProtectedSourceSchemaVerifier;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec.SelectedReadReceipts;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.DataSplit;

/** Format-independent identity checks shared by retained metadata qualification and its selected split coverage. */
@Internal
public final class DatasetSelectedSourceEvidence {
    private DatasetSelectedSourceEvidence() {}

    /** Checks selected physical schema, saved source identity and the exact protected compilation together. */
    public static void requireSelection(DatasetSourceHold hold, SplitSourceDescriptor scan, byte[] compiledSchema) {
        var source = hold.source();
        var selected = scan.readBinding().orElseThrow(
                () -> new IllegalStateException("Dataset compiled source lacks its exact selected declaration"));
        var physical = selected.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                .or(() -> selected.handle().tableIdentity()).orElseThrow(
                        () -> new IllegalStateException(
                                "Dataset compiled source lacks its selected physical identity"));
        var expected = new TableIdentity(source.format(), source.uuid(), source.location(),
                source.schemaFingerprint());
        if (!scan.qualifiedName().equals(source.id()) || !hold.readIdentity().equals(selected.sourceIdentity())
                || selected.snapshotId().isEmpty()
                || !Long.toString(selected.snapshotId().orElseThrow()).equals(source.snapshot())
                || !expected.equals(physical)
                || (ConnectorFormat.fromFormatName(source.format()) == ConnectorFormat.PAIMON
                        && selected.schemaIdentity().isEmpty())) {
            throw new IllegalStateException("Dataset compiled selected member differs from its retained source");
        }
        ProtectedSourceSchemaVerifier.verifySelectedMember(
                new QualifiedTableName(scan.catalogName(), scan.schemaName(), scan.tableName()), selected,
                compiledSchema);
    }

    /** Binds partition descriptors to the complete independently reopened catalog publication. */
    static void requirePartitionPublication(DataSplit split, AcceptedSourceSnapshotRef accepted) {
        var detail = split.getFileDetail();
        if (!detail.hasScanPartition() || !detail.getScanPartition().hasAcceptedSnapshot()
                || !accepted.equals(detail.getScanPartition().getAcceptedSnapshot())) {
            throw new IllegalStateException("Retained partition differs from its exact catalog publication");
        }
    }

    /** Match the independently resolved provider, bucket, root and revision scope before asking the SDK. */
    static void requirePartitionRoute(DataSplit split, ObjectLocation route) {
        var publication = split.getFileDetail().getScanPartition().getAcceptedSnapshot();
        var provider = route.profile().type().name().toLowerCase(Locale.ROOT);
        String root = provider + "://" + route.profile().bucket() + "/" + route.baseKey();
        if (!split.hasCatalog() || !publication.getCatalog().equals(split.getCatalog())
                || !root.equals(publication.getDatasetUri()) || !root.equals(split.getOpaqueLocation())
                || !java.security.MessageDigest.isEqual(publication.getExactRevisionScopeSha256().toByteArray(),
                        java.util.HexFormat.of().parseHex(route.revisionScopeSha256()))) {
            throw new IllegalArgumentException("Retained partition differs from its original provider route");
        }
    }

    /** Reuse the route owner, rather than guessing a provider from a receipt or requiring S3 downstream. */
    static SelectedReadReceipts requirePartitionReceipts(DataSplit split, ObjectLocation route) {
        requirePartitionRoute(split, route);
        var selection = NativeDatasetReadReceiptCodec.decodeOriginalSelection(
                split.getFileDetail().getScanPartition());
        var provider = route.profile().type();
        route.requireRevisionPath(provider, selection.manifest().revision());
        for (var receipt : selection.objects()) {
            route.requireRevisionPath(provider, receipt.revision());
        }
        return selection;
    }

    /**
     * Checks canonical split metadata against the admitted source. This is not membership, provider
     * version, or dispatch authority; a format's exact retained owner/descriptor proof is still required.
     */
    public static void requireSplit(DatasetSourceHold hold, DataSplit split) {
        var source = hold.source();
        var format = ConnectorFormat.fromFormatName(source.format());
        boolean catalogRequired = switch (format) {
            case LANCE, PAIMON -> true;
            case ICEBERG -> false;
        };
        if (!source.id().equals(split.getSourceId()) || split.getSplitId().isBlank()
                || !split.getUnknownFields().asMap().isEmpty()
                || !source.snapshot().equals(split.getSourceSnapshot())
                || !format.connectorId().equals(split.getConnectorId())
                || (catalogRequired && !split.hasCatalog())
                || (split.hasCatalog() && !Sha256Digests.matchesSha256(
                        split.getCatalog().toByteArray(), hold.catalogSha256()))) {
            throw new IllegalStateException("Dataset candidate split differs from exact retained member");
        }
        if (format == ConnectorFormat.PAIMON) {
            ExactSourceReadContract.require(split);
        }
    }
}
