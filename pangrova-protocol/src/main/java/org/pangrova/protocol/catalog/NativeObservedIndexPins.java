package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceTableKey;
import java.util.Optional;

/** The pin and admission projection must be issued by the same catalog transaction. */
@org.pangrova.common.api.annotation.Internal
public interface NativeObservedIndexPins extends ManagedSourceCatalog {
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
