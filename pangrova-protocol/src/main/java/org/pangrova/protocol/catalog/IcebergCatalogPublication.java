package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;

import java.util.List;
import java.util.Objects;

/** Private SDK JDBC publication candidate. Physical acceptances remain in the original slot ledger. */
public final class IcebergCatalogPublication {
    /** Maximum selected slot references in one private SDK publication. */
    public static final int MAX_MEMBERS = 100_000;

    private IcebergCatalogPublication() {}

    /** Both locations are exact provider-version members, not names inferred from a current listing. */
    public record Request(String baseMetadataUri, String metadataUri) {
        public Request {
            if (Objects.requireNonNull(baseMetadataUri).isBlank()
                    || Objects.requireNonNull(metadataUri).isBlank() || baseMetadataUri.equals(metadataUri)) {
                throw new IllegalArgumentException("Iceberg publication needs distinct exact metadata files");
            }
        }
    }

    /** Format-discovered current-snapshot closure. The host independently re-seals its retained slot rows. */
    public record Evidence(long snapshotId, long sequence, String membershipDigest,
            List<CatalogObjectMembership.Required> selected) {
        public Evidence {
            selected = List.copyOf(selected);
            if (snapshotId <= 0 || sequence <= 0 || selected.isEmpty() || selected.size() > MAX_MEMBERS
                    || !Sha256Digests.isSha256Hex(membershipDigest)) {
                throw new IllegalArgumentException("Invalid Iceberg SDK publication evidence");
            }
        }
    }
}
