package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One selected SQL DROP or RENAME. The original UUID and observed schema bind the authorized statement. */
@Internal
public record PaimonTableChange(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256,
        String tenant, String actor, long authorizationRevision, String catalog, String schema, String table,
        String incarnation, long catalogRevision, UUID uuid, String declarationSha256, long schemaRevision,
        Optional<PublishedHead> published, Optional<TableRenameTarget> destination, Instant deadline) {
    private enum Action {
        DROP_EMPTY("DROP-EMPTY", SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_DROP_EMPTY_VALUE),
        DROP_PUBLISHED("DROP-PUBLISHED", SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_DROP_PUBLISHED_VALUE),
        RENAME("RENAME", SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_RENAME_VALUE);

        private final byte[] operation;
        private final byte[] statement;
        private final int kind;

        Action(String domain, int kind) {
            this.operation = ascii("PANGROVA-META-ORIGINAL-PAIMON-" + domain + "-OP-V17\0");
            this.statement = ascii("PANGROVA-META-ORIGINAL-PAIMON-" + domain + "-DDL-V17\0");
            this.kind = kind;
        }
    }

    private Action action() {
        if (destination.isPresent()) return Action.RENAME;
        return published.isPresent() ? Action.DROP_PUBLISHED : Action.DROP_EMPTY;
    }

    /** Exact publication selected in the same read view as the name and immutable declaration. */
    public record PublishedHead(long appliedRevision, long snapshotId, UUID reference, String publicationSha256) {
        public PublishedHead {
            PaimonWriteTaskContract.requireReference(reference);
            digestBytes(publicationSha256);
            if (appliedRevision <= 0 || snapshotId <= 0) {
                throw new IllegalArgumentException("Invalid published Paimon head");
            }
        }
    }

    public PaimonTableChange {
        Objects.requireNonNull(owner);
        destination.ifPresent(target -> target.requireChange(schema, table));
        Objects.requireNonNull(deadline);
        digestBytes(acceptanceSha256);
        digestBytes(declarationSha256);
        if (authorizationRevision <= 0 || catalogRevision <= 0 || schemaRevision <= 0
                || published.filter(head -> head.appliedRevision() <= schemaRevision).isPresent()
                || uuid.equals(new UUID(0, 0)) || deadline.isAfter(owner.anchor().expiresAt())) {
            throw new IllegalArgumentException("Invalid Paimon table identity");
        }
    }

    private byte[] body() {
        return encode(out -> {
            SourceCatalogIntentCodec.writeOwner(out, owner);
            out.write(digestBytes(acceptanceSha256));
            text(out, tenant, 765);
            text(out, actor, 1536);
            out.writeLong(authorizationRevision);
            text(out, catalog, 1024);
            text(out, schema, 1024);
            text(out, table, 1024);
            text(out, incarnation, 1024);
            out.writeLong(catalogRevision);
            out.writeLong(uuid.getMostSignificantBits());
            out.writeLong(uuid.getLeastSignificantBits());
            out.write(digestBytes(declarationSha256));
            out.writeLong(schemaRevision);
            if (destination.isPresent()) out.writeBoolean(published.isPresent());
            if (published.isPresent()) {
                var head = published.orElseThrow();
                out.writeLong(head.appliedRevision());
                out.writeLong(head.snapshotId());
                out.writeLong(head.reference().getMostSignificantBits());
                out.writeLong(head.reference().getLeastSignificantBits());
                out.write(digestBytes(head.publicationSha256()));
            }
            if (destination.isPresent()) destination.orElseThrow().writeTo(out, 1024);
        });
    }

    public String statementSha256() {
        return HexFormat.of().formatHex(hash(action().statement, body()));
    }

    SourceAuthorityMutationRequest request(ReadRoute route) {
        var operation = ByteString.copyFrom(hash(action().operation,
                encode(out -> text(out, owner.anchor().executionId(), 128))));
        var command = SourcePublicationIntentCodec.command(action().kind, operation, body(), deadline);
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline);
        return switch (action()) {
            case DROP_EMPTY -> request.setPaimonDropEmpty(command.envelope()).build();
            case DROP_PUBLISHED -> request.setPaimonDropPublished(command.envelope()).build();
            case RENAME -> request.setPaimonRename(command.envelope()).build();
        };
    }

    boolean matches(org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt receipt) {
        var digest = switch (action()) {
            case DROP_EMPTY -> receipt.getPaimonDropEmptySha256();
            case DROP_PUBLISHED -> receipt.getPaimonDropPublishedSha256();
            case RENAME -> receipt.getPaimonRenameSha256();
        };
        return receipt.getAppliedRevision() > published.map(PublishedHead::appliedRevision).orElse(schemaRevision)
                && SourceAuthorityChecks.digestMatches(statementSha256(), digest);
    }
}
