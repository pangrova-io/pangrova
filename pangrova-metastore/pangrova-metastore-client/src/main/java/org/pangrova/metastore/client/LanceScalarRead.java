package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import java.util.Optional;
import java.util.List;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import java.util.UUID;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

/** Shapes of an admitted Lance SQL metadata decision. No variant grants DATA or Blob access. */
public final class LanceScalarRead {
    private LanceScalarRead() {}
    public sealed interface Decision permits ProtectedRequired,Ordinary {}
    public record ProtectedRequired(String policySha256) implements Decision {}
    /** Only the format decoder uses the original table. SQL and authorization use the selected current name. */
    public record NameBinding(String originalTable, long appliedRevision, String originalPayloadSha256) {
        public NameBinding {
            if (originalTable.isBlank() || appliedRevision <= 0) {
                throw new IllegalArgumentException("Missing Lance source binding");
            }
            SourceCatalogIntentCodec.digestBytes(originalPayloadSha256);
        }
    }
    /** Original index members are scoped to this SQL owner and the same authorized published head. */
    public record Btree(int fieldId, LanceDeclarationClient.Source members) {
        public Btree {
            if (fieldId < 0 || members.indexes().isEmpty() || members.data().isEmpty()) {
                throw new IllegalArgumentException("Missing original OSS B-tree field or members");
            }
        }
        public List<ExactReceipt> ordered() {
            return java.util.stream.Stream.concat(members.indexes().stream(), members.data().stream()).toList();
        }

        public String membershipSha256() {
            var scope = new CatalogObjectMembership.Scope(members.head().storageScope(), members.head().uri());
            return CatalogObjectMembership.retained(scope, ordered().stream()
                    .map(member -> member.toMembershipReceipt(scope)).iterator()).digest(scope);
        }
    }
    public record Ordinary(SourcePublicationIntentCodec.SourceIdentity source,UUID uuid,long headRevision,long version,
            long rows,String fingerprint,String schemaSha256,ByteString document,ExactReceipt manifest,ByteString pin,
            Optional<Btree> btree, Optional<NameBinding> nameBinding) implements Decision {
        public Ordinary(SourcePublicationIntentCodec.SourceIdentity source,UUID uuid,long headRevision,long version,
                long rows,String fingerprint,String schemaSha256,ByteString document,ExactReceipt manifest,ByteString pin) {
            this(source,uuid,headRevision,version,rows,fingerprint,schemaSha256,document,manifest,pin,
                    Optional.empty(),Optional.empty());
        }
        public Ordinary {
            if (!source.datasetUri().startsWith(btree.isPresent() ? "oss://" : "s3://")) {
                throw new IllegalArgumentException("Different SQL pin provider");
            }
        }
        public org.pangrova.protocol.catalog.OrdinaryLanceScalarPin fragmentPin(long authRevision) {
            return new org.pangrova.protocol.catalog.OrdinaryLanceScalarPin(authRevision,version,headRevision,
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(pin.toByteArray()),fingerprint,manifest.sha256(),btree.isPresent());
        }
    }
}
