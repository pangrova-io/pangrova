// SPDX-License-Identifier: Apache-2.0
package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetPhysicalLocator.ManifestPartition;
import org.pangrova.protocol.source.SourceSnapshotCodec.PublicationIdentity;

import static org.junit.jupiter.api.Assertions.assertThrows;

class LanceDatasetPartitionCoverageTest {
    private static PublicationIdentity source(long version) {
        return new PublicationIdentity(version, "a".repeat(64), "b".repeat(64), "c".repeat(64));
    }

    @Test void refusesPartialDuplicatesAndOtherPublicationsBeforeSealing() {
        var original = source(7);
        var coverage = new LanceDatasetPartitionCoverage(original, 5);
        assertThrows(IllegalStateException.class, () -> coverage.finish(0));
        coverage.accept(new ManifestPartition(original, 19, 2));
        assertThrows(IllegalStateException.class, () -> coverage.finish(1));
        assertThrows(IllegalStateException.class, () -> coverage.accept(new ManifestPartition(original, 19, 2)));
        assertThrows(IllegalStateException.class, () -> coverage.accept(new ManifestPartition(source(8), 42, 3)));
        assertThrows(IllegalStateException.class, () -> coverage.accept(new ManifestPartition(original, 42, 4)));
        coverage.accept(new ManifestPartition(original, 42, 3));
        assertThrows(IllegalStateException.class, () -> coverage.finish(1));
        coverage.finish(2);
    }

    @Test void zeroAllowedOnlyForTheVerifiedPositiveEmptySourceWithoutMembers() {
        var original = source(1);
        var coverage = new LanceDatasetPartitionCoverage(original, 0);
        assertThrows(IllegalStateException.class, () -> coverage.accept(new ManifestPartition(original, 0, 0)));
        assertThrows(IllegalStateException.class, () -> coverage.finish(1));
        coverage.finish(0);
    }
}
