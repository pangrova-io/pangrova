package org.pangrova.persistence.indexing.postgresql.metadata;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;

import java.security.MessageDigest;
import java.util.HexFormat;

/** The existing scalar publication transcript, shared by publication and metadata verification. */
final class ScalarManifestTranscript {
    private final MessageDigest digest = Sha256Digests.sha256();
    private long objects;
    private long rows;
    private long bytes;

    private ScalarManifestTranscript(String indexId, String sourceId, int generation,
            String snapshot, String artifactType, IndexGenerationFormat format) {
        update(indexId);
        update(sourceId);
        update(Integer.toString(generation));
        update(snapshot);
        update(artifactType);
        update(format.formatId());
        update(Integer.toString(format.majorVersion()));
        update(Integer.toString(format.minorVersion()));
        update(format.schemaSha256());
        // The established digest transcript does not include the writer marker.
        // Readers qualify the complete format and writer separately.
    }

    static ScalarManifestTranscript forPublication(IndexPublicationRequest request) {
        return new ScalarManifestTranscript(request.indexId(), request.sourceId(), request.generation(),
                request.sourceSnapshot(), request.artifactType(), request.format());
    }

    static ScalarManifestTranscript forManifest(IndexGenerationManifest manifest) {
        return new ScalarManifestTranscript(manifest.indexId(), manifest.sourceId(), manifest.generation(),
                manifest.sourceSnapshot(), manifest.artifactType(), manifest.format());
    }

    /** The caller supplies mappings in the established Java String key order. */
    void append(IndexFileMapping mapping) {
        objects = Math.addExact(objects, 1);
        rows = Math.addExact(rows, mapping.rowCount());
        bytes = Math.addExact(bytes, mapping.indexSizeBytes());
        update(mapping.dataFilePath());
        update(mapping.indexFilePath());
        update(mapping.checksum());
        update(Long.toString(mapping.rowCount()));
        update(Long.toString(mapping.indexSizeBytes()));
        update(mapping.snapshotToken());
        update(Long.toString(mapping.sequenceNum()));
    }

    private void update(String value) {
        Sha256Digests.updateUtf8Frame(digest, value);
    }

    Summary finish() {
        return new Summary(objects, rows, bytes, HexFormat.of().formatHex(digest.digest()));
    }

    record Summary(long objectCount, long rowCount, long totalBytes, String sha256) {
        boolean matches(IndexGenerationManifest manifest) {
            return objectCount == manifest.objectCount() && rowCount == manifest.rowCount()
                    && totalBytes == manifest.totalBytes()
                    && Sha256Digests.equalSha256(sha256, manifest.manifestSha256());
        }
    }
}
