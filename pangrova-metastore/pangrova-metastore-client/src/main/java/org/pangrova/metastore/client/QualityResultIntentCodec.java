package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.QualityResultAuthorityClient.Intent;
import org.pangrova.metastore.client.SourceObjectTransfer.Commit;
import org.pangrova.metastore.client.SourceObjectTransfer.Phase;
import org.pangrova.metastore.client.SourceObjectTransfer.Reserve;
import org.pangrova.metastore.client.SourceObjectTransfer.Start;
import org.pangrova.metastore.client.SourceObjectTransfer.Transferred;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.HexFormat;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** A logical event survives reply loss. A changed body cannot become a second operation. */
final class QualityResultIntentCodec {
    private static final long MAX_BYTES = 1024 * 1024;
    private static final byte[] EVENT = ascii("PANGROVA-META-QUALITY-RESULT-EVENT-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-QUALITY-RESULT-OP-V17\0");
    private static final byte[] STATEMENT = ascii("PANGROVA-META-ORIGINAL-QUALITY-RESULT-V17\0");

    private QualityResultIntentCodec() {}

    static void requireExecution(String executionId) {
        encode(out -> text(out, executionId, 128));
    }

    static void requireSelection(long revision, List<Long> ids) {
        if (ids.isEmpty() || ids.size() > 64) {
            throw new IllegalArgumentException("Manual quality RUN requires between 1 and 64 rules");
        }
        long previous = 0;
        for (long id : ids) {
            if (id <= previous || id > revision) throw new IllegalArgumentException("Invalid quality rule selection");
            previous = id;
        }
    }

    private static void selection(DataOutputStream out, long revision, List<Long> ids) throws IOException {
        requireSelection(revision, ids);
        out.writeLong(revision);
        out.writeShort(ids.size());
        for (long id : ids) out.writeLong(id);
    }

    static String eventSha256(String tenant, String executionId, long revision, List<Long> ids) {
        QualityRuleIntentCodec.identifier(tenant, 256);
        return HexFormat.of().formatHex(hash(EVENT, encode(out -> {
            text(out, tenant, 256);
            text(out, executionId, 128);
            selection(out, revision, ids);
            out.writeByte(1); // manual RUN
        })));
    }

    private static String event(Intent intent) {
        return eventSha256(intent.scope().tenant(), intent.owner().anchor().executionId(),
                intent.ruleRevision(), intent.ruleIds());
    }

    static String statementSha256(Intent intent) {
        return HexFormat.of().formatHex(hash(STATEMENT, body(intent, new Reserve())));
    }

    static SourceAuthorityMutationRequest request(ReadRoute route, Intent intent, Phase phase, Instant deadline) {
        var operation = operation(event(intent), phase.tag());
        var encoded = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_QUALITY_RESULT_VALUE,
                operation, body(intent, phase), deadline);
        return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                .setQualityResult(encoded.envelope()).build();
    }

    static ByteString operation(String event, int phase) {
        return ByteString.copyFrom(hash(OPERATION, encode(out -> {
            out.write(digestBytes(event));
            out.writeByte(phase);
        })));
    }

    private static byte[] body(Intent intent, Phase phase) {
        return encode(out -> {
            out.writeByte(phase.tag());
            QualityRuleIntentCodec.writeScope(out, intent.owner(), intent.acceptanceSha256(), intent.scope());
            selection(out, intent.ruleRevision(), intent.ruleIds());
            if (intent.writeGate().isPresent()) {
                var original = intent.writeGate().orElseThrow().original();
                out.writeByte(2);
                out.writeLong(original.catalogRevision());
                out.writeLong(original.expectedHeadRevision());
                out.write(digestBytes(original.commitFingerprint()));
            } else {
                out.writeBoolean(intent.resultIssuer().isPresent());
            }
            if (intent.resultIssuer().isPresent()) {
                var issuer = intent.resultIssuer().orElseThrow();
                out.write(digestBytes(issuer.certificateSha256()));
                out.writeLong(issuer.enrollmentRevision());
            }
            if (intent.writeGate().isPresent()) {
                for (var measurement : intent.writeGate().orElseThrow().measurements()) {
                    out.writeLong(measurement.totalRows());
                    out.writeLong(measurement.failedRows());
                }
            }
            var target = new ObjectTarget(intent.target(), intent.contentSha256());
            out.write(ImmutableRootRefCodec.encodeTarget(target, MAX_BYTES));
            out.write(digestBytes(intent.sourceSha256()));
            out.write(digestBytes(intent.provider().certificate()));
            out.writeLong(intent.provider().enrollmentRevision());
            if (phase instanceof Transferred proof) {
                var original = new ObjectRef(proof.original(), intent.contentSha256());
                target.requireMatches(original, MAX_BYTES);
                out.write(digestBytes(proof.startSha256()));
                ImmutableRootRefCodec.writeObject(out, original);
            }
        });
    }

    static SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent, Phase phase,
            SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var row = receipt.getQualityResult();
        if (receipt.getAppliedRevision() <= intent.ruleRevision() || !receipt.hasQualityResult()
                || row.getAction() != phase.tag()
                || !SourceAuthorityChecks.digestMatches(event(intent), row.getEventSha256())
                || !SourceAuthorityChecks.digestMatches(intent.contentSha256(), row.getContentSha256())
                || row.hasStartSha256() == (phase instanceof Reserve)
                || row.hasCommittedAt() != (phase instanceof Commit)
                || phase instanceof Start && !request.getIntentSha256().equals(row.getStartSha256())
                || phase instanceof Transferred proof
                && !SourceAuthorityChecks.digestMatches(proof.startSha256(), row.getStartSha256())) {
            throw invalid("Changed quality result receipt");
        }
        if (row.hasCommittedAt()) {
            var at = MetaWireCodec.decodeInstant(row.getCommittedAt());
            if (at.getNano() % 1000 != 0 || at.isAfter(MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()))) {
                throw invalid("Invalid quality result commit time");
            }
        }
        return receipt;
    }
}
