package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Action;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Create;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Intent;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Publish;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.PublishVersion;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Reserve;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Start;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Transferred;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.HexFormat;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Canonical source action 43. Physical object contents never enter the command. */
final class SemanticDefinitionIntentCodec {
    private static final long MAX_BYTES = 1024 * 1024;
    private static final int MAX_TEXT = 2048;
    private static final int MAX_CELL = 64 * 1024;
    private static final byte[] STATEMENT = ascii("PANGROVA-META-ORIGINAL-SEMANTIC-DDL-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-ORIGINAL-SEMANTIC-OP-V17\0");

    private SemanticDefinitionIntentCodec() {}

    static String statementSha256(Intent intent) {
        var body = body(intent, intent.operation() instanceof Create ? new Reserve() : new PublishVersion());
        return HexFormat.of().formatHex(hash(STATEMENT, body));
    }

    static SourceAuthorityMutationRequest request(ReadRoute route, Intent intent, Action action, Instant deadline) {
        var operation = ByteString.copyFrom(hash(OPERATION, encode(out -> {
            text(out, intent.queryId(), 128);
            out.writeByte(action.tag());
        })));
        var encoded = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_SEMANTIC_VALUE,
                operation, body(intent, action), deadline);
        return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                .setSemantic(encoded.envelope()).build();
    }

    private static byte[] body(Intent intent, Action action) {
        if ((intent.operation() instanceof Publish) != (action instanceof PublishVersion)) {
            throw new IllegalArgumentException("Mismatched Semantic View operation");
        }
        return encode(out -> {
            out.writeByte(action.tag());
            SourceCatalogIntentCodec.writeOwner(out, intent.owner());
            out.write(digestBytes(intent.acceptanceSha256()));
            var scope = intent.scope();
            text(out, scope.tenant(), MAX_TEXT);
            text(out, scope.principal(), MAX_TEXT);
            out.writeLong(scope.authorizationRevision());
            text(out, scope.catalog(), MAX_TEXT);
            text(out, scope.schema(), MAX_TEXT);
            text(out, intent.view(), MAX_TEXT);
            out.writeLong(intent.version());
            if (intent.operation() instanceof Publish publication) {
                out.write(digestBytes(intent.definitionSha256()));
                var epoch = publication.expectedEpoch();
                out.writeBoolean(epoch.isPresent());
                if (epoch.isPresent()) out.writeLong(epoch.getAsLong());
                return;
            }
            var draft = (Create) intent.operation();
            var target = new ObjectTarget(draft.target(), intent.definitionSha256());
            out.write(ImmutableRootRefCodec.encodeTarget(target, MAX_BYTES));
            out.writeBoolean(draft.ifNotExists());
            out.writeShort(intent.sources().size());
            for (var source : intent.sources()) {
                text(out, scope.tenant(), MAX_TEXT);
                text(out, source.catalog(), MAX_TEXT);
                text(out, source.schema(), MAX_TEXT);
                text(out, source.table(), MAX_TEXT);
                if (out.size() > MAX_CELL) throw new IllegalArgumentException("Semantic View dependencies too large");
            }
            out.write(digestBytes(draft.actor().certificate()));
            out.writeLong(draft.actor().enrollmentRevision());
            if (action instanceof Transferred proof) {
                var original = new ObjectRef(proof.original(), intent.definitionSha256());
                target.requireMatches(original, MAX_BYTES);
                out.write(digestBytes(proof.startSha256()));
                ImmutableRootRefCodec.writeObject(out, original);
            }
        });
    }

    static SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent, Action action,
            SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var row = receipt.getSemantic();
        boolean existing = row.getExisting();
        boolean publication = action instanceof PublishVersion;
        boolean started = action.tag() >= 2 && action.tag() <= 5;
        if (!receipt.hasSemantic() || row.getAction() != action.tag() || row.getVersion() != intent.version()
                || !SourceAuthorityChecks.digestMatches(intent.definitionSha256(), row.getDefinitionSha256())
                || row.hasStartSha256() != started || row.hasPublicationEpoch() != publication
                || row.hasCommittedAt() != (existing || action.tag() >= 5)
                || existing && (!(intent.operation() instanceof Create create) || !create.ifNotExists()
                || action.tag() != 1 && action.tag() != 5)) {
            throw invalid("Changed Semantic View receipt");
        }
        if (action instanceof Start && !request.getIntentSha256().equals(row.getStartSha256())
                || action instanceof Transferred proof
                && !SourceAuthorityChecks.digestMatches(proof.startSha256(), row.getStartSha256())) {
            throw invalid("Changed Semantic View original START");
        }
        if (intent.operation() instanceof Publish publish
                && !SourceAuthorityChecks.nextRevision(publish.expectedEpoch().orElse(0), row.getPublicationEpoch())) {
            throw invalid("Unexpected Semantic View publication epoch");
        }
        if (row.hasCommittedAt()) {
            var at = MetaWireCodec.decodeInstant(row.getCommittedAt());
            if (at.getNano() % 1000 != 0 || at.isAfter(MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()))) {
                throw invalid("Invalid Semantic View commit time");
            }
        }
        return receipt;
    }
}
