package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.v2.GeneratedColumnSet;

import java.util.HexFormat;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Typed selection for a real committed INSERT, not an invented foreground BUILD statement. */
@Internal
public record GeneratedAppendAdmission(SourceCoordinatorActor actor, CoordinatorProcessFence holder, long term,
        GeneratedWorkReader.Work original, GeneratedColumnSet definitions, String target) {
    static final String PREFIX = "generated-append-v17:";
    private static final byte[] DOMAIN = ascii("PANGROVA-GENERATED-APPEND-TARGET-V17\0");

    public GeneratedAppendAdmission {
        CoordinatorMembershipIntentCodec.requireFence(holder);
        if (term <= 0 || original.revision() <= 0 || !actor.coordinatorId().equals(holder.getIdentity().getCoordinatorId())
                || !actor.coordinatorIncarnation().equals(holder.getIdentity().getIncarnation())
                || !original.declaration().equals(Sha256Digests.sha256Hex(definitions.toByteArray()))
                || definitions.getDefinitionsList().stream().filter(d -> d.getTargetColumn().equals(target)).count() != 1) {
            throw new IllegalArgumentException("Generated build lacks its exact committed declaration and process fence");
        }
    }

    public static String slot(String query, String proposal, String target) {
        var body = encode(out -> {
            text(out, query, 128);
            out.write(digestBytes(proposal));
            text(out, target, 1024);
        });
        return PREFIX + HexFormat.of().formatHex(hash(DOMAIN, body));
    }

    byte[] prepare(String generation, boolean held, ByteString certificate) {
        if (!certificate.equals(ByteString.copyFrom(actor.certificateSha256()))) {
            throw new IllegalArgumentException("Wrong generated source owner");
        }
        var canonical = definitions.toByteArray();
        return encode(out -> {
            out.writeByte(10);
            out.write(actor.certificateSha256());
            out.writeLong(actor.enrollmentRevision());
            CoordinatorMembershipIntentCodec.fence(out, holder);
            out.writeLong(term);
            out.writeLong(original.revision());
            text(out, original.query(), 128);
            out.write(digestBytes(original.proposal()));
            text(out, target, 1024);
            out.writeInt(canonical.length);
            out.write(canonical);
            text(out, original.tenant(), 1024);
            out.write(digestBytes(generation));
            out.writeByte(held ? 2 : 1);
        });
    }

    byte[] request(GenerationClient.Submission submitted, ByteString certificate) {
        if (!certificate.equals(ByteString.copyFrom(actor.certificateSha256()))
                || !submitted.tenant().equals(original.tenant()) || !submitted.principal().equals(original.principal())
                || !submitted.idempotency().equals(slot(original.query(), original.proposal(), target))
                || !"GENERATED_COLUMN_VALUES".equals(submitted.artifactType()) || !"BUILD".equals(submitted.executionKind())
                || submitted.pages().isEmpty() || submitted.pages().stream().map(GenerationClient.Page::stage).distinct().count() != 1) {
            throw new IllegalArgumentException("Generated build is not the original source-mapped Native work");
        }
        var canonical = definitions.toByteArray();
        return encode(out -> {
            out.writeByte(8);
            out.write(actor.certificateSha256());
            out.writeLong(actor.enrollmentRevision());
            CoordinatorMembershipIntentCodec.fence(out, holder);
            out.writeLong(term);
            out.writeLong(original.revision());
            text(out, original.query(), 128);
            out.write(digestBytes(original.proposal()));
            text(out, target, 1024);
            out.writeInt(canonical.length);
            out.write(canonical);
            out.write(submitted.canonical());
        });
    }
}
