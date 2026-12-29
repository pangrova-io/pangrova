package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadSource;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority;

import java.util.Optional;
import java.util.function.Predicate;

/** Catalog operations belong to the selected deployment. Native control only supplies live Worker eligibility. */
interface NativeDatasetAuthorities {

    ManagedSourceCatalog catalog(SourceCatalogDeployment deployment, EligibleReads eligible);

    RealtimeEventPublicationAuthority eventPublication();

    record EligibleReads(Predicate<PaimonOssLogicalReadSource> logicalRoot,
                         Predicate<PaimonAcceptedSnapshotPlacementSource> history,
                         Predicate<RetainedIcebergSnapshot> equality,
                         Predicate<RetainedIcebergSnapshot> mixed) {}

    /** The pin and admission projection must be issued by the same catalog transaction. */
    interface ObservedIndexes extends ManagedSourceCatalog {
        record Residual(int fieldId, ByteString residualSha256) {
            public Residual {
                if (fieldId < 0 || residualSha256.size() != 32) {
                    throw new IllegalArgumentException("Invalid residual index evidence");
                }
            }
        }

        Optional<Integer> pinObservedSearchIndex(SourceTableKey key, AcceptedSourceSnapshot source,
                String field, String queryId, SnapshotPinOwner pin);

        Optional<Integer> pinObservedScalarIndex(SourceTableKey key, AcceptedSourceSnapshot source,
                String field, String queryId, SnapshotPinOwner pin, int segments);

        Optional<Residual> pinObservedResidualScalarIndex(SourceTableKey key, AcceptedSourceSnapshot source,
                String field, String queryId, SnapshotPinOwner pin);
    }
}
