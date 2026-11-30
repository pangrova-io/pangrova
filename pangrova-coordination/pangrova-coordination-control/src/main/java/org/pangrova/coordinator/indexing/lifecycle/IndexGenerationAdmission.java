package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;

import java.util.HexFormat;
import java.util.Optional;

/** Prior-generation provenance that requires full replacement, never reuse or deletion. */
final class IndexGenerationAdmission {
    private IndexGenerationAdmission() {
    }

    static Optional<String> incompatibility(IndexDescriptor descriptor, IndexGenerationManifest active) {
        var format = active.format();
        if (!IndexGenerationFormat.permitsScalarProjection(descriptor, format.writerBuildId())) {
            return Optional.of("declared_projection_required");
        }
        if (BuiltInCapabilityIdentifiers.DISKANN_ARTIFACT_FORMAT_ID.equals(format.formatId())) {
            var qualified = BuiltInCapabilityCatalog.diskAnnArtifactFormat();
            if (!qualified.getWriterBuildId().equals(format.writerBuildId())
                    || qualified.getMajorVersion() != format.majorVersion()
                    || qualified.getMinorVersion() != format.minorVersion()
                    || !Sha256Digests.equalSha256(format.schemaSha256(),
                            HexFormat.of().formatHex(qualified.getSchemaSha256().toByteArray()))) {
                return Optional.of("diskann_reachability_provenance_required");
            }
        }
        return Optional.empty();
    }
}
