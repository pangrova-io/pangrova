package org.pangrova.generation.codec.format;

import com.google.protobuf.ByteString;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;

import java.util.HexFormat;

/** Carries the original generation output and provider receipt into a signed artifact read binding. */
public final class GenerationOutputWireCodec {
    private GenerationOutputWireCodec() {}

    public static ArtifactObject encode(GenerationOutput output) {
        var builder = ArtifactObject.newBuilder()
                .setObjectId(output.objectId())
                .setOpaqueUri(output.opaqueUri())
                .setSizeBytes(output.sizeBytes())
                .setChecksum(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(output.checksumSha256()))))
                .setEncryptionKeyRef(output.encryptionKeyRef())
                .setS3VersionId(output.s3VersionId())
                .setObjectRole(output.objectRole())
                .setSourceObjectId(output.sourceObjectId())
                .setRowCount(output.rowCount())
                .setOrdinal(output.ordinal())
                .setScope(switch (output.scope()) {
                    case SOURCE_OBJECT -> ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT;
                    case WORK_UNIT -> ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT;
                    case GENERATION -> ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_GENERATION;
                });
        output.exactRevision().ifPresent(revision -> builder.setExactRevision(ObjectRevisionCodec.encode(revision)));
        return builder.build();
    }
}
