package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Create;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Drop;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Intent;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Canonical source action 44. The original execution fixes the operation ID across status lookups. */
final class QualityRuleIntentCodec {
    private static final int ASCII_DELETE = 0x7f;
    private static final int NEXT_LINE = 0x85;
    private static final int MAX_EXPRESSION_BYTES = 4096;
    private static final int MAX_PRINCIPAL_BYTES = 512 * 3;
    private static final int MAX_NAME_BYTES = 512 * 3;
    private static final int MAX_MESSAGE_BYTES = 1024 * 3;
    private static final int MAX_SCHEDULE_BYTES = 128 * 3;
    private static final byte[] STATEMENT = ascii("PANGROVA-META-ORIGINAL-QUALITY-RULE-DDL-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-ORIGINAL-QUALITY-RULE-OP-V17\0");

    private QualityRuleIntentCodec() {}

    static void field(String value, int units) {
        if (value == null || value.length() > units) throw new IllegalArgumentException("Invalid quality field");
        utf8(value, 3 * units);
    }

    static void expression(String value) {
        utf8(value, MAX_EXPRESSION_BYTES);
    }

    static void identifier(String value, int bytes) {
        utf8(value, bytes);
        if (value.equals("*") || value.chars().anyMatch(c -> c < 32 || c == ASCII_DELETE)) {
            throw new IllegalArgumentException("Invalid quality identifier");
        }
    }

    static void name(String value) {
        if (value == null || value.length() > 512) throw new IllegalArgumentException("Invalid quality rule name");
        identifier(value, MAX_NAME_BYTES);
    }

    private static void utf8(String value, int bytes) {
        try {
            SourceCatalogIntentCodec.utf8(value, bytes);
            if (value.codePoints().allMatch(c -> Character.isWhitespace(c) || Character.isSpaceChar(c)
                    || c == NEXT_LINE)) {
                throw new IllegalArgumentException("Blank quality rule text");
            }
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Malformed quality rule text", malformed);
        }
    }

    static String statementSha256(Intent intent) {
        return HexFormat.of().formatHex(hash(STATEMENT, body(intent)));
    }

    static SourceAuthorityMutationRequest request(ReadRoute route, Intent intent, Instant deadline) {
        var operation = ByteString.copyFrom(hash(OPERATION, encode(out -> {
            text(out, intent.owner().anchor().executionId(), 128);
            out.writeByte(intent.action().tag());
        })));
        var encoded = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_QUALITY_RULE_VALUE,
                operation, body(intent), deadline);
        return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                .setQualityRule(encoded.envelope()).build();
    }

    static void writeScope(java.io.DataOutputStream out, SourceCatalogIntentCodec.DdlOwner owner,
            String acceptanceSha256, QualityRuleAuthorityClient.Scope scope) throws IOException {
        SourceCatalogIntentCodec.writeOwner(out, owner);
        out.write(digestBytes(acceptanceSha256));
        text(out, scope.principal(), MAX_PRINCIPAL_BYTES);
        out.writeLong(scope.authorizationRevision());
        text(out, scope.tenant(), 256);
        text(out, scope.catalog(), 256);
        text(out, scope.catalogIncarnation(), 256);
        text(out, scope.schema(), 256);
        text(out, scope.table(), 256);
        out.writeLong(scope.tableUuid().getMostSignificantBits());
        out.writeLong(scope.tableUuid().getLeastSignificantBits());
    }

    private static byte[] body(Intent intent) {
        return encode(out -> {
            var action = intent.action();
            out.writeByte(action.tag());
            writeScope(out, intent.owner(), intent.acceptanceSha256(), intent.scope());
            text(out, action.name(), MAX_NAME_BYTES);
            if (action instanceof Drop drop) {
                out.writeLong(drop.ruleId());
                return;
            }
            var create = (Create) action;
            text(out, create.expression(), MAX_EXPRESSION_BYTES);
            out.writeByte(create.severity().tag);
            out.writeBoolean(create.message().isPresent());
            if (create.message().isPresent()) text(out, create.message().orElseThrow(), MAX_MESSAGE_BYTES);
            out.writeBoolean(create.schedule().isPresent());
            if (create.schedule().isPresent()) text(out, create.schedule().orElseThrow(), MAX_SCHEDULE_BYTES);
        });
    }

    static SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent,
            SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var row = receipt.getQualityRule();
        long revision = receipt.getAppliedRevision();
        if (!receipt.hasQualityRule() || row.getAction() != intent.action().tag() || row.getRuleId() <= 0
                || intent.action() instanceof Create && row.getRuleId() != revision
                || intent.action() instanceof Drop drop
                && (row.getRuleId() != drop.ruleId() || drop.ruleId() >= revision)
                || !row.hasCommittedAt()) {
            throw invalid("Changed quality rule receipt");
        }
        var at = ReadObservationChecks.requireInstant(row.getCommittedAt(), "Invalid quality rule commit time");
        if (at.getNano() % 1000 != 0 || at.isAfter(MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()))) {
            throw invalid("Invalid quality rule commit time");
        }
        return receipt;
    }
}
