package org.pangrova.protocol.catalog;

import java.util.Map;
import java.util.HashMap;
import java.net.URI;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.List;
import java.util.Objects;

/** Private SDK JDBC publication candidate. Physical acceptances remain in the original slot ledger. */
public final class IcebergCatalogPublication {
    /** Maximum selected slot references in one private SDK publication. */
    public static final int MAX_MEMBERS = 100_000;

    private IcebergCatalogPublication() {}

    /** Qualified logical mutation of the original journal intent, not a provider write permission. */
    public enum Operation {
        APPEND, WHOLE_TABLE_OVERWRITE;

        /** Resolve only a qualified logical operation from the original, fenced write intent. */
        public static Operation require(String writeMode, long baseSnapshot) {
            return switch (writeMode) {
                case "INSERT" -> APPEND;
                case "OVERWRITE" -> {
                    if (baseSnapshot <= 0) {
                        throw new IllegalArgumentException("Exact Iceberg overwrite needs an accepted parent snapshot");
                    }
                    yield WHOLE_TABLE_OVERWRITE;
                }
                default -> throw new IllegalArgumentException("Unqualified exact Iceberg publication operation");
            };
        }
    }

    /** Frozen original write membership reopened by the host after authorizing a historical table read. */
    public record Retained(CatalogWriteObjectReservation.Plan plan, String metadataUri, long snapshot,
            long sequence, String digest, Map<String, CatalogObjectMembership.Receipt> members) {
        public Retained {
            Objects.requireNonNull(plan);
            Objects.requireNonNull(metadataUri);
            members = Map.copyOf(members);
            if (snapshot <= 0 || sequence <= 0 || !Sha256Digests.isSha256Hex(digest)
                    || members.size() > MAX_MEMBERS || !members.containsKey(metadataUri)) {
                throw new IllegalArgumentException("Incomplete retained Iceberg publication");
            }
        }

        /** Reconstructs a read snapshot from the accepted members of this catalog deployment. */
        public RetainedIcebergSnapshot forRead(SourceCatalogDeclaration catalog) {
            if (!plan.deployment().equals(catalog.deployment())) {
                throw new IllegalArgumentException("Iceberg membership belongs to another catalog deployment");
            }
            var files = new HashMap<String, RetainedIcebergSnapshot.Member>();
            members.forEach((uri, member) -> {
                var revision = new ExactObjectRevision(plan.provider(), member.namespaceId(),
                        URI.create(uri).getRawPath().substring(1), member.version(), member.bytes());
                if (!uri.equals(member.uri()) || !plan.scope().namespaceId().equals(member.namespaceId())) {
                    throw new IllegalArgumentException("Iceberg member differs from its catalog scope");
                }
                files.put(uri, new RetainedIcebergSnapshot.Member(revision, member.sha256()));
            });
            var key = new SourceTableKey(plan.tenant(),
                    new SchemaTableName(plan.schema(), plan.table()));
            return new RetainedIcebergSnapshot(catalog, key, plan.tableUuid(),
                    plan.scope().tableRoot(), metadataUri, snapshot, sequence, digest, files);
        }
    }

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
