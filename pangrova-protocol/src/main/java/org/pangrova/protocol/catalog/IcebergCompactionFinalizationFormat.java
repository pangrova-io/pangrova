package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;

/** Exact artifact-owned SDK final metadata operation, after the original fully verified Worker settlement. */
@Internal
public interface IcebergCompactionFinalizationFormat {
    /** Existing original finite working budget, with the host's explicit local spool/range owner. */
    record MetadataResources(Path spool, long fileBytes, long spoolBytes, int windowBytes, int readStreams) {
        public MetadataResources {
            Objects.requireNonNull(spool);
            if (!spool.isAbsolute() || fileBytes <= 0 || spoolBytes < fileBytes
                    || windowBytes <= 0 || readStreams <= 0) {
                throw new IllegalArgumentException("Invalid original Iceberg metadata resources");
            }
        }

        /** Bounds this exact metadata owner within the original admitted run budget. */
        public void requireWithin(CompactionPlan.Budget original) {
            long ranges = Math.multiplyExact((long) windowBytes, readStreams);
            if (spoolBytes > original.maxWorkingSetBytesPerGroup()
                    || ranges > original.maxWorkingSetBytesPerGroup() - spoolBytes) {
                throw new IllegalArgumentException("Iceberg final metadata resources exceed the original run");
            }
        }
    }

    IcebergCompactionAdmission.FinalCandidate prepare(IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements, Map<String, String> resolvedCatalog,
            MetadataResources resources) throws IOException;

    /** The actual installed verifier must not create a new physical candidate or new slot. */
    IcebergCompactionAdmission.FinalCandidate verify(IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements, IcebergCatalogPublication.Request request,
            Map<String, String> resolvedCatalog, MetadataResources resources) throws IOException;
}
