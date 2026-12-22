package org.pangrova.indexing.pruning;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.indexing.api.pruning.IndexHint;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.PaimonReadMode;

import java.util.List;
import java.util.Optional;

/** Proves that file-level index evaluation concerns one exact selected table snapshot. */
@Internal
public final class IndexSplitSourceProof {
    private IndexSplitSourceProof() {}

    static boolean qualifies(List<ConnectorSplit> splits, List<IndexHint> hints, String selectedSnapshot) {
        if (hints.isEmpty() || selectedSnapshot == null || selectedSnapshot.isBlank()) {
            return false;
        }
        String selectedSource = sourceId(hints.get(0));
        if (hints.stream().anyMatch(hint -> !selectedSource.equals(sourceId(hint)))) {
            return false;
        }
        return splits.stream().allMatch(split -> split.indexPruningFilePaths().isEmpty()
                || matches(split, selectedSource, selectedSnapshot));
    }

    /** Remote artifacts may only be selected for the same exact managed source deployment. */
    static Optional<CatalogExecutionBinding> originalCatalog(List<ConnectorSplit> splits) {
        CatalogExecutionBinding selected = null;
        for (var split : splits) {
            var paths = split.indexPruningFilePaths();
            if (paths.isEmpty()) continue;
            var data = CanonicalConnectorSplit.from(split);
            if (!paths.equals(ExactSourceReadContract.indexPruningFilePaths(data))
                    || selected != null && !selected.equals(data.getCatalog())) {
                return Optional.empty();
            }
            selected = data.getCatalog();
        }
        return Optional.ofNullable(selected);
    }

    private static String sourceId(IndexHint hint) {
        var descriptor = hint.descriptor();
        return String.join(".", descriptor.catalogName(), descriptor.schemaName(), descriptor.tableName());
    }

    /** Legacy free-form properties and missing typed evidence cannot authorize pruning. */
    static boolean matches(ConnectorSplit split, String sourceId, String snapshot) {
        if (!(split instanceof CanonicalConnectorSplit canonical)) {
            return false;
        }
        return matches(canonical.toDataSplit(), sourceId, snapshot);
    }

    /** Examines the canonical execution contract without decoding legacy split properties. */
    public static boolean matches(DataSplit data, String sourceId, String snapshot) {
        if (data == null || sourceId == null || sourceId.isBlank()
                || snapshot == null || snapshot.isBlank() || !data.hasFileDetail()
                || !sourceId.equals(data.getSourceId()) || !snapshot.equals(data.getSourceSnapshot())) {
            return false;
        }
        var detail = data.getFileDetail();
        if (detail.hasIceberg() && "iceberg".equals(data.getConnectorId())) {
            return matchesIceberg(detail.getIceberg(), snapshot);
        }
        if (detail.hasPaimon() && "paimon".equals(data.getConnectorId())) {
            return matchesPaimon(detail.getPaimon(), snapshot);
        }
        return false;
    }

    private static boolean matchesIceberg(org.pangrova.protocol.v2.IcebergSplitDetail iceberg, String snapshot) {
        return iceberg.getSnapshotId() > 0 && snapshot.equals(Long.toString(iceberg.getSnapshotId()))
                && (iceberg.getReadMode() == IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT
                    || iceberg.getReadMode() == IcebergReadMode.ICEBERG_READ_MODE_TIME_TRAVEL);
    }

    private static boolean matchesPaimon(org.pangrova.protocol.v2.PaimonSplitDetail paimon, String snapshot) {
        return paimon.getSnapshotId() > 0 && snapshot.equals(Long.toString(paimon.getSnapshotId()))
                && paimon.getReadMode() == PaimonReadMode.PAIMON_READ_MODE_APPEND
                && !paimon.getNeedsMerge() && !paimon.getDeletionVectorsEnabled()
                && !paimon.getChangelogMode() && paimon.getPrimaryKeysCount() == 0;
    }
}
