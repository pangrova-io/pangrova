package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.GeneratedColumnSet;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** The compact source manifest references the complete original Native cohort for every declared target. */
@Internal
public record GeneratedAppendManifest(ByteString bytes, String build, String digest) {
    public static GeneratedAppendManifest of(GeneratedWorkReader.Work work, GeneratedColumnSet definitions,
            List<GenerationClient.Work> builds) throws IOException {
        if (builds.isEmpty() || builds.size() > 256 || builds.size() != definitions.getDefinitionsCount()
                || !work.declaration().equals(Sha256Digests.sha256Hex(definitions.toByteArray()))) throw invalid();
        var bytes = new ByteArrayOutputStream();
        var head = work.source();
        try (var out = new DataOutputStream(bytes)) {
            out.write(ascii("PANGROVA-GENERATED-APPEND-MANIFEST-V17\0"));
            text(out, work.query(), 128);
            out.write(digestBytes(work.proposal()));
            out.writeLong(head.uuid().getMostSignificantBits());
            out.writeLong(head.uuid().getLeastSignificantBits());
            out.writeLong(head.head());
            out.writeLong(head.snapshot());
            out.write(digestBytes(head.metadataSha256()));
            out.write(digestBytes(work.declaration()));
            out.writeShort(builds.size());
            var jobs = new HashSet<String>();
            for (int n = 0; n < builds.size(); n++) {
                var build = builds.get(n);
                var job = build.original();
                var hold = build.generatedHold().orElseThrow(GeneratedAppendManifest::invalid);
                var publication = build.publication().orElseThrow(GeneratedAppendManifest::invalid);
                var target = definitions.getDefinitions(n).getTargetColumn();
                if (!jobs.add(job.job()) || !job.tenant().equals(work.tenant()) || !job.principal().equals(work.principal())
                        || !job.idempotency().equals(GeneratedAppendAdmission.slot(work.query(), work.proposal(), target))
                        || !hold.query().equals(work.query()) || !hold.proposal().equals(work.proposal())
                        || !hold.target().equals(target) || !hold.table().equals(head.uuid()) || hold.snapshot() != head.snapshot()
                        || !hold.metadata().equals(head.metadataSha256()) || hold.phase() == GeneratedSourceHold.Phase.INTENDED
                        || work.publication().isEmpty() && hold.phase() != GeneratedSourceHold.Phase.PINNED) throw invalid();
                text(out, target, 1024);
                text(out, job.job(), 1024);
                out.write(Sha256Digests.sha256().digest(job.canonical()));
                out.write(digestBytes(publication.manifest()));
                out.write(digestBytes(publication.reports()));
            }
        }
        var value = bytes.toByteArray();
        if (value.length > 1024 * 1024) throw invalid();
        String build = HexFormat.of().formatHex(hash(ascii("PANGROVA-GENERATED-NATIVE-BUILD-V17\0"), value));
        return new GeneratedAppendManifest(ByteString.copyFrom(value), build, Sha256Digests.sha256Hex(value));
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Generated source manifest differs from the original Native build roster");
    }
}
