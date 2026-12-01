package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.v2.ArtifactFormatRef;

import java.util.HexFormat;
import java.util.Optional;

/** Prior-generation provenance that requires full replacement, never reuse or deletion. */
final class IndexGenerationAdmission {
    static final String EXACT_SCALAR_SOURCE_REQUIRED = "exact_scalar_source_required";

    private IndexGenerationAdmission() {
    }

    static Optional<String> incompatibility(IndexDescriptor descriptor, IndexGenerationManifest active) {
        var format = active.format();
        if (!descriptor.indexType().requiresNativeArtifact()
                && !format.isExactScalar(descriptor.indexType(), active.artifactType())) {
            return Optional.of(EXACT_SCALAR_SOURCE_REQUIRED);
        }
        if (descriptor.indexType() != IndexType.VECTOR) {
            return BuiltInCapabilityCatalog.requiresTrustedGraphProducer(format.formatId())
                    ? Optional.of("native_graph_provenance_required") : Optional.empty();
        }
        final ArtifactFormatRef qualified;
        try {
            qualified = BuiltInCapabilityCatalog.vectorArtifactFormat(
                    descriptor.properties().getOrDefault("algorithm", "HNSW"));
        } catch (IllegalArgumentException unsupported) {
            return BuiltInCapabilityCatalog.requiresTrustedGraphProducer(format.formatId())
                    ? Optional.of("native_graph_provenance_required") : Optional.empty();
        }
        if ((BuiltInCapabilityCatalog.requiresTrustedGraphProducer(qualified.getFormatId())
                || BuiltInCapabilityCatalog.requiresTrustedGraphProducer(format.formatId()))
                && !matches(format, qualified)) {
            String reason = switch (qualified.getFormatId()) {
                case BuiltInCapabilityIdentifiers.HNSW_ARTIFACT_FORMAT_ID ->
                        "hnsw_strong_level_zero_provenance_required";
                case BuiltInCapabilityIdentifiers.DISKANN_ARTIFACT_FORMAT_ID ->
                        "diskann_reachability_provenance_required";
                default -> "native_graph_provenance_required";
            };
            return Optional.of(reason);
        }
        return Optional.empty();
    }

    private static boolean matches(IndexGenerationFormat actual, ArtifactFormatRef expected) {
        return expected.getFormatId().equals(actual.formatId())
                && expected.getWriterBuildId().equals(actual.writerBuildId())
                && expected.getMajorVersion() == actual.majorVersion()
                && expected.getMinorVersion() == actual.minorVersion()
                && Sha256Digests.equalSha256(actual.schemaSha256(),
                        HexFormat.of().formatHex(expected.getSchemaSha256().toByteArray()));
    }
}
