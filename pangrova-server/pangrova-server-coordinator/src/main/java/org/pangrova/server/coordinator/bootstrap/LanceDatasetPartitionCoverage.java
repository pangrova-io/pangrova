// SPDX-License-Identifier: Apache-2.0
package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.DatasetPhysicalLocator;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/** Physical row coverage for one append-only published source, independent of how many files carry its fragments. */
final class LanceDatasetPartitionCoverage {
    private final SourceSnapshotCodec.PublicationIdentity original;
    private final long rows;
    private final Set<Long> ids = new HashSet<>();
    private long observed;

    LanceDatasetPartitionCoverage(SourceSnapshotCodec.PublicationIdentity original, long rows) {
        this.original = Objects.requireNonNull(original);
        if (rows < 0) throw incomplete();
        this.rows = rows;
    }

    void accept(DatasetPhysicalLocator member) {
        if (!(member instanceof DatasetPhysicalLocator.ManifestPartition split)
                || !original.equals(split.publication()) || rows == 0 || ids.contains(split.partitionId())
                || split.physicalRows() > rows - observed) throw incomplete();
        ids.add(split.partitionId());
        observed += split.physicalRows();
    }

    void finish(int sealedCount) {
        if (ids.size() != sealedCount || observed != rows || (rows == 0) != ids.isEmpty()) throw incomplete();
    }

    private static IllegalStateException incomplete() {
        return new IllegalStateException("Incomplete original Lance physical partition coverage");
    }
}
