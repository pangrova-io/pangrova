package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.util.PropertyUtil;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

/** Ordinary SDK manifest compaction; never rewrites data or delete files. */
final class IcebergManifestRewrite {
    private static final Logger LOG = LoggerFactory.getLogger(IcebergManifestRewrite.class);
    private static final int MAX_RECEIPT_SNAPSHOTS = 64;
    static final String REWRITE_ID = "pangrova.rewrite.manifests.id";

    private IcebergManifestRewrite() {}

    record Counts(long before, long after, long replaced, long created) {}

    record Result(OptionalLong snapshotId, Optional<Counts> counts) {
        String observation() {
            if (counts.isEmpty()) return "ACKNOWLEDGED_UNOBSERVED";
            return counts.orElseThrow().replaced() == 0 ? "NO_WORK" : "COMMITTED";
        }
    }

    static Result execute(Table table) {
        table.refresh();
        Snapshot before = table.currentSnapshot();
        if (before == null) return noWork(0);
        IcebergManifestCompatibility.requireSelected(table, before);
        List<ManifestFile> manifests = before.allManifests(table.io());
        long target = PropertyUtil.propertyAsLong(table.properties(), TableProperties.MANIFEST_TARGET_SIZE_BYTES,
                TableProperties.MANIFEST_TARGET_SIZE_BYTES_DEFAULT);
        Set<String> selected = selectedDataManifests(manifests, target);
        if (selected.isEmpty()) return noWork(manifests.size());
        String rewriteId = UUID.randomUUID().toString();
        // The SDK's rewrite is a no-op without clusterBy. Group by historical spec
        // (not individual partition values) so writer multiplicity is independent
        // of partition cardinality, and let its target-size rolling writer pack files.
        table.rewriteManifests().clusterBy(DataFile::specId)
                .rewriteIf(manifest -> selected.contains(manifest.path()))
                .set(REWRITE_ID, rewriteId).commit();
        return observeAcknowledged(table, rewriteId);
    }

    private static Set<String> selectedDataManifests(List<ManifestFile> manifests, long target) {
        Map<Integer, Integer> smallBySpec = new HashMap<>();
        for (var manifest : manifests) {
            if (manifest.content() == ManifestContent.DATA && manifest.length() < target) {
                smallBySpec.merge(manifest.partitionSpecId(), 1, Integer::sum);
            }
        }
        Set<String> result = new HashSet<>();
        for (var manifest : manifests) {
            if (manifest.content() != ManifestContent.DATA) continue;
            if (manifest.hasDeletedFiles() || (manifest.length() < target
                    && smallBySpec.getOrDefault(manifest.partitionSpecId(), 0) > 1)) {
                result.add(manifest.path());
            }
        }
        return Set.copyOf(result);
    }

    /** Read the SDK's own immutable operation summary, not the subsequently visible table head. */
    static Result observeAcknowledged(Table table, String rewriteId) {
        try {
            table.refresh();
            Snapshot current = table.currentSnapshot();
            for (int checked = 0; current != null && checked < MAX_RECEIPT_SNAPSHOTS; checked++) {
                if (rewriteId.equals(current.summary().get(REWRITE_ID))
                        && DataOperations.REPLACE.equals(current.operation())) {
                    return result(current);
                }
                Long parent = current.parentId();
                current = parent == null ? null : table.snapshot(parent);
            }
        } catch (RuntimeException failure) {
            LOG.warn("event=iceberg_manifest_rewrite_observation_unavailable id={}", rewriteId, failure);
        }
        // The real SDK commit was acknowledged. Do not claim a failure or
        // attribute manifest counts to an unrelated later snapshot.
        return new Result(OptionalLong.empty(), Optional.empty());
    }

    private static Result result(Snapshot committed) {
        var summary = committed.summary();
        long kept = count(summary, SnapshotSummary.KEPT_MANIFESTS_COUNT);
        long replaced = count(summary, SnapshotSummary.REPLACED_MANIFESTS_COUNT);
        long created = count(summary, SnapshotSummary.CREATED_MANIFESTS_COUNT);
        return new Result(OptionalLong.of(committed.snapshotId()), Optional.of(
                new Counts(Math.addExact(kept, replaced), Math.addExact(kept, created), replaced, created)));
    }

    private static long count(Map<String, String> summary, String key) {
        long count = Long.parseLong(summary.get(key));
        if (count < 0) throw new IllegalStateException("Invalid SDK manifest rewrite count");
        return count;
    }

    private static Result noWork(long count) {
        return new Result(OptionalLong.empty(), Optional.of(new Counts(count, count, 0, 0)));
    }
}
