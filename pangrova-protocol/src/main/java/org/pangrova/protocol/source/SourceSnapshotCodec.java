package org.pangrova.protocol.source;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.common.crypto.Sha256Digests;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;

/** Canonical source membership encoding shared by write allocation, metadata RPC and physical split readers. */
public final class SourceSnapshotCodec {
    private SourceSnapshotCodec() {}

    /** Encodes immutable accepted membership under the exact current authorized catalog binding. */
    public static AcceptedSourceSnapshotRef encode(AcceptedSourceSnapshot reference, CatalogExecutionBinding catalog) {
        requireCatalog(catalog);
        if (!reference.deployment().catalog().equals(catalog.getCatalogName())
                || !reference.deployment().incarnation().equals(catalog.getCatalogIncarnationId())
                || reference.deployment().revision() != catalog.getCatalogRevision()) {
            throw new IllegalArgumentException("Accepted source belongs to another catalog deployment");
        }
        return AcceptedSourceSnapshotRef.newBuilder().setCatalog(catalog).setTableId(reference.tableId())
                .setTableGeneration(reference.generation()).setDatasetUri(reference.datasetUri())
                .setVersion(reference.version())
                .setManifestRelativePath(reference.manifestRelativePath())
                .setManifestSha256(checksum(reference.manifestSha256()))
                .setPhysicalSchemaSha256(checksum(reference.schemaSha256())).setSizeBytes(reference.manifestSize())
                .setNamingScheme(reference.namingScheme()).setMembershipId(reference.membershipId())
                .setTenantId(reference.tenant())
                .setAcceptedOriginCatalogRevision(reference.acceptedOriginRevision())
                .setExactRevisionScopeSha256(ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(reference.exactRevisionScopeSha256()))).build();
    }

    /** Decodes the canonical membership proof and rejects another deployment or unknown fields. */
    public static AcceptedSourceSnapshot decode(AcceptedSourceSnapshotRef reference, CatalogExecutionBinding catalog) {
        LanceBlobExtentProfile.requireLegacySnapshot(reference);
        return decodeOriginal(reference, catalog);
    }

    /** Typed extent header only; the original retained closure root and receipt are validated separately. */
    public static AcceptedSourceSnapshotRef encodeExtent(AcceptedSourceSnapshot reference,
            CatalogExecutionBinding catalog) {
        return encode(reference, catalog).toBuilder()
                .setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK).build();
    }

    /** Explicit typed source header. Ordinary callers must never silently downgrade it to legacy. */
    public static AcceptedSourceSnapshot decodeExtent(AcceptedSourceSnapshotRef reference,
            CatalogExecutionBinding catalog) {
        if (reference.getClosureProfile() != LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK) {
            throw new IllegalArgumentException("Typed Blob extent requires its exact source profile");
        }
        return decodeOriginal(reference, catalog);
    }

    /** Decode an extent append parent bound to the current deployment and its exact storage scope. */
    public static AcceptedSourceSnapshot decodeCurrentExtent(AcceptedSourceSnapshotRef reference,
            CatalogExecutionBinding catalog) {
        var parent = decodeExtent(reference, catalog);
        LanceBlobExtentProfile.sourceScope(parent);
        if (!encodeExtent(parent, catalog).equals(reference)) {
            throw new IllegalArgumentException("Noncanonical accepted extent parent");
        }
        return parent;
    }

    private static AcceptedSourceSnapshot decodeOriginal(AcceptedSourceSnapshotRef reference,
            CatalogExecutionBinding catalog) {
        requireCatalog(catalog);
        if (!reference.getUnknownFields().asMap().isEmpty() || !reference.hasCatalog()
                || !reference.getCatalog().equals(catalog)) {
            throw new IllegalArgumentException("Accepted source catalog binding differs");
        }
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment(catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), catalog.getCatalogRevision()), reference.getTenantId(),
                reference.getTableId(),
                reference.getTableGeneration(), reference.getDatasetUri(), reference.getVersion(),
                reference.getManifestRelativePath(),
                digest(reference.getManifestSha256()), digest(reference.getPhysicalSchemaSha256()),
                reference.getSizeBytes(),
                reference.getNamingScheme(), reference.getMembershipId(), reference.getAcceptedOriginCatalogRevision(),
                java.util.HexFormat.of().formatHex(reference.getExactRevisionScopeSha256().toByteArray()));
    }

    /** Connector-neutral exact publication identity consumed by durable descriptor metadata. */
    public record PublicationIdentity(long version, String membershipId, String manifestSha256, String schemaSha256) {
        public PublicationIdentity {
            if (version <= 0 || !Sha256Digests.isSha256Hex(membershipId)
                    || !Sha256Digests.isSha256Hex(manifestSha256) || !Sha256Digests.isSha256Hex(schemaSha256)) {
                throw new IllegalArgumentException("Incomplete accepted publication identity");
            }
        }
    }

    /** An immutable projection of a validated accepted snapshot, without any connector runtime objects. */
    public sealed interface AcceptedPublication permits AcceptedPublicationProof {
        String tenant();
        String tableId();
        String datasetUri();
        String exactRevisionScopeSha256();
        PublicationIdentity identity();
    }

    private record AcceptedPublicationProof(String tenant, String tableId, String datasetUri,
            String exactRevisionScopeSha256, PublicationIdentity identity) implements AcceptedPublication {}

    /** Decode the original wire proof before exposing its neutral metadata projection. */
    public static AcceptedPublication publication(AcceptedSourceSnapshotRef reference,
            CatalogExecutionBinding catalog) {
        return publication(decode(reference, catalog));
    }

    /** Use only the already validated connector snapshot at the boundary. */
    public static AcceptedPublication publication(AcceptedSourceSnapshot accepted) {
        var hex = java.util.HexFormat.of();
        var identity = new PublicationIdentity(accepted.version(), accepted.membershipId(),
                hex.formatHex(accepted.manifestSha256()), hex.formatHex(accepted.schemaSha256()));
        return new AcceptedPublicationProof(accepted.tenant(), accepted.tableId(), accepted.datasetUri(),
                accepted.exactRevisionScopeSha256(), identity);
    }

    private static void requireCatalog(CatalogExecutionBinding catalog) {
        if (!catalog.getUnknownFields().asMap().isEmpty() || catalog.getCatalogName().isBlank()
                || !"lance".equals(catalog.getConnectorProvider())
                || catalog.getCatalogIncarnationId().isBlank() || catalog.getCatalogRevision() <= 0) {
            throw new IllegalArgumentException("Accepted source needs a complete Lance execution deployment");
        }
        digest(catalog.getConfigurationFingerprint());
    }

    private static Checksum checksum(byte[] bytes) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(bytes))
                .build();
    }
    private static byte[] digest(Checksum checksum) {
        if (!checksum.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32) {
            throw new IllegalArgumentException("Accepted source requires SHA-256 evidence");
        }
        return checksum.getDigest().toByteArray();
    }
}
