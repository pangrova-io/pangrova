package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/** Read-only signed input. No table adoption, mutation, materialization or provider retention authority. */
@Experimental
public record ExternalPaimonReadSnapshot(Inventory inventory, String closureSha256) {
    private static final String PREFIX = "paimon-external-v161:";
    public static final int MAX_MEMBERS = 256;
    public static final int MAX_METADATA_BYTES = 8 * 1024 * 1024;

    public ExternalPaimonReadSnapshot {
        Objects.requireNonNull(inventory);
        if (!Sha256Digests.isSha256Hex(closureSha256)) throw invalid();
    }

    /** The two V161 objects come first, followed by the complete SDK-selected manifest and DATA roster. */
    public record Inventory(SourceCatalogDeployment deployment, SourceTableKey key, String catalogSha256,
            String registrationId, String registrationSha256, String externalRoot, String tableRoot, long snapshot,
            String snapshotUuid, String schemaSha256, List<MetadataReceipt> metadata, List<MetadataReceipt> data) {
        public Inventory {
            Objects.requireNonNull(deployment);
            Objects.requireNonNull(key);
            metadata = List.copyOf(metadata);
            data = List.copyOf(data);
            if (snapshot <= 0 || !java.util.UUID.fromString(snapshotUuid).toString().equals(snapshotUuid)
                    || !Sha256Digests.isSha256Hex(catalogSha256) || !Sha256Digests.isSha256Hex(registrationSha256)
                    || !Sha256Digests.isSha256Hex(schemaSha256) || !registrationId.matches("[A-Za-z0-9_-]{1,128}")
                    || metadata.size() < 3 || data.isEmpty() || metadata.size() + data.size() > MAX_MEMBERS
                    || !metadata.get(0).uri().equals(tableRoot + "/snapshot/snapshot-" + snapshot)
                    || !metadata.get(1).uri().equals(tableRoot + "/schema/schema-0")) throw invalid();
            StorageObjectScope.contained("oss", externalRoot, tableRoot);
            var scope = metadata.get(0).revision().scopeSha256();
            var paths = new HashSet<String>();
            long bytes = 0;
            for (var member : metadata) {
                requireMember(member, tableRoot, scope, paths);
                bytes = Math.addExact(bytes, member.revision().sizeBytes());
                if (bytes > MAX_METADATA_BYTES || (!member.equals(metadata.get(0)) && !member.equals(metadata.get(1))
                        && !member.uri().startsWith(tableRoot + "/manifest/"))) {
                    throw invalid();
                }
            }
            for (var member : data) {
                requireMember(member, tableRoot, scope, paths);
                if (!member.uri().endsWith(".parquet")) throw invalid();
            }
        }

        private static void requireMember(MetadataReceipt member, String root, String scope, HashSet<String> paths) {
            StorageObjectScope.object("oss", root, member.uri());
            if (!paths.add(member.uri()) || member.revision().provider() != StorageType.OSS
                    || !scope.equals(member.revision().scopeSha256())) throw invalid();
        }

        /** Exact SQL identity for the protected registration, without dotted-name parsing. */
        public QualifiedTableName table() {
            return new QualifiedTableName(deployment.catalog(), key.table().schema(), key.table().table());
        }
    }

    public String sourceIdentity() { return PREFIX + inventory.registrationSha256() + ":" + closureSha256; }

    public static boolean isExternalRead(ConnectorReadSelection read) {
        return read.sourceIdentity().startsWith(PREFIX);
    }

    public static boolean hasRegistration(ConnectorReadSelection read, String digest) {
        return Sha256Digests.isSha256Hex(digest) && read.sourceIdentity().startsWith(PREFIX + digest + ":")
                && Sha256Digests.isSha256Hex(read.sourceIdentity().substring(PREFIX.length() + digest.length() + 1));
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Incomplete external Paimon OSS read inventory");
    }
}
