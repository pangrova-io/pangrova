package org.pangrova.protocol.catalog;

import java.util.HexFormat;
import java.util.Set;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;

/** Distinct release evidence for Paimon metadata and LOOKUP MOR reads. Grants no data access. */
@Internal
public record PaimonSnapshotHistoryQualification(Set<String> cohorts, String nativeInventorySha256) {
    private static final int MAX_COHORTS = 32;
    private static final String LOOKUP = "PAIMON211:S3:LOOKUP_MOR_READ_V1:";
    private static final String PREFIX = "PAIMON211:S3:ACCEPTED_HISTORY_V2:";

    public PaimonSnapshotHistoryQualification {
        cohorts = Set.copyOf(cohorts);
        if (cohorts.isEmpty() || cohorts.size() > MAX_COHORTS || cohorts.stream().anyMatch(token -> !valid(token))
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw new IllegalArgumentException("Expected independent Paimon snapshot history acceptance");
        }
    }

    private static boolean valid(String token) {
        if (token == null) return false;
        String prefix = token.startsWith(LOOKUP) ? LOOKUP : PREFIX;
        return token.startsWith(prefix) && Sha256Digests.isSha256Hex(token.substring(prefix.length()));
    }

    /** A new process may reuse release evidence, never a task or its registration. */
    public boolean supports(PaimonAcceptedSnapshotPlacementSource source, String workerId,
            WorkerExecutionIdentity worker,
            CapabilityInventory inventory) {
        return worker != null && inventoryMatches(inventory)
                && cohorts.contains(cohort(source, workerId, worker.admissionDomainId()));
    }

    /** Require the actual installed Native inventory to match the signed release. */
    public void requireInventory(CapabilityInventory inventory) {
        CapabilityInventoryCodec.validate(inventory);
        if (!inventoryMatches(inventory)) {
            throw new IllegalStateException("Paimon snapshot history evidence belongs to another Native release");
        }
    }

    private boolean inventoryMatches(CapabilityInventory inventory) {
        return inventory != null && CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                && Sha256Digests.equalSha256(nativeInventorySha256,
                        Sha256Digests.sha256Hex(inventory.toByteArray()));
    }

    /** Constructs the same immutable placement scope as the receipt split, without creating another lease. */
    public static PaimonAcceptedSnapshotPlacementSource source(PaimonServingCatalog.Selected boundary) {
        return source(boundary, MetadataTableKind.SNAPSHOTS);
    }

    /** One signed relation has no authority over a sibling relation, even on the same root. */
    public static PaimonAcceptedSnapshotPlacementSource source(PaimonServingCatalog.Selected boundary,
            MetadataTableKind kind) {
        if (kind != MetadataTableKind.SNAPSHOTS && kind != MetadataTableKind.FILES
                && kind != MetadataTableKind.PARTITIONS) {
            throw new IllegalArgumentException("Unsupported Paimon accepted relation");
        }
        return placement(boundary, "$" + kind.suffix(), false);
    }

    public static PaimonAcceptedSnapshotPlacementSource lookupMorSource(PaimonServingCatalog.Selected boundary) {
        return placement(boundary, "", true);
    }

    private static PaimonAcceptedSnapshotPlacementSource placement(PaimonServingCatalog.Selected boundary,
            String suffix, boolean lookup) {
        var root = boundary.publication().root();
        var declaration = boundary.declaration();
        var deployment = root.deployment();
        if (!deployment.equals(declaration.deployment()) || !"paimon".equals(declaration.provider())
                || (!declaration.allowedTenants().isEmpty() && !declaration.allowedTenants().contains(root.tenant()))) {
            throw new IllegalArgumentException("Paimon history is outside its original catalog authority");
        }
        StorageObjectScope.object("s3", declaration.properties().get("warehouse"), root.scope().tableRoot());
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
        return new PaimonAcceptedSnapshotPlacementSource(binding, root.tenant(), root.scope().tableRoot(),
                new QualifiedTableName(deployment.catalog(), root.schema(),
                        root.table() + suffix).toString(), lookup);
    }

    /** Sign the persistent ownership domain, not the new incarnation created after proof verification. */
    public static String cohort(PaimonAcceptedSnapshotPlacementSource source, String workerId,
            String admissionDomainId) {
        var catalog = source.catalog();
        var checksum = catalog.getConfigurationFingerprint();
        var location = StorageObjectScope.canonical("s3", source.tableRoot());
        if (!"paimon".equals(catalog.getConnectorProvider()) || catalog.getCatalogName().isBlank()
                || catalog.getCatalogIncarnationId().isBlank() || catalog.getCatalogRevision() <= 0
                || !catalog.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32 || !checksum.getUnknownFields().asMap().isEmpty()
                || source.tenant().isBlank() || location.getRawPath().length() <= 1
                || workerId == null || workerId.isBlank()
                || admissionDomainId == null
                || !java.util.UUID.fromString(admissionDomainId).toString().equals(admissionDomainId)
                || !source.relation().startsWith(catalog.getCatalogName() + ".")
                || (source.lookupMorRead() ? source.relation().contains("$")
                        : !source.relation().endsWith("$snapshots") && !source.relation().endsWith("$files")
                        && !source.relation().endsWith("$partitions"))) {
            throw new IllegalArgumentException("Invalid exact Paimon snapshot history cohort");
        }
        var digest = Sha256Digests.sha256();
        String domain = source.lookupMorRead() ? "pangrova-paimon-lookup-mor-read-v1"
                : "pangrova-paimon-snapshot-history-v2";
        for (String frame : new String[] {domain, catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), Long.toString(catalog.getCatalogRevision()),
                HexFormat.of().formatHex(checksum.getDigest().toByteArray()), source.tenant(), source.tableRoot(),
                source.relation(), workerId, admissionDomainId}) {
            Sha256Digests.updateUtf8Frame(digest, frame);
        }
        return (source.lookupMorRead() ? LOOKUP : PREFIX) + HexFormat.of().formatHex(digest.digest());
    }
}
