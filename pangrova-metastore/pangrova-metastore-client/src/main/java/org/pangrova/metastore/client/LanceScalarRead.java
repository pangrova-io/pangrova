package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import java.util.UUID;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

/** Shapes of an admitted Lance SQL metadata decision. No variant grants DATA or Blob access. */
public final class LanceScalarRead {
    private LanceScalarRead() {}
    public sealed interface Decision permits ProtectedRequired,Ordinary {}
    public record ProtectedRequired(String policySha256) implements Decision {}
    public record Ordinary(SourcePublicationIntentCodec.SourceIdentity source,UUID uuid,long headRevision,long version,
            long rows,String fingerprint,String schemaSha256,ByteString document,ExactReceipt manifest,ByteString pin) implements Decision {
        public org.pangrova.protocol.catalog.OrdinaryLanceScalarPin fragmentPin(long authRevision) {
            return new org.pangrova.protocol.catalog.OrdinaryLanceScalarPin(authRevision,version,headRevision,
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(pin.toByteArray()),fingerprint,manifest.sha256());
        }
    }
}
