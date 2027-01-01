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

/** One selected SQL DROP. The original UUID and observed schema bind the authorized statement. */
@Internal
public record PaimonTableRetirement(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256,
        String tenant, String actor, long authorizationRevision, String catalog, String schema, String table,
        String incarnation, long catalogRevision, UUID uuid, String declarationSha256, long schemaRevision,
        Optional<PublishedHead> published, Instant deadline) {
    private static final byte[] OPERATION = ascii("PANGROVA-META-ORIGINAL-PAIMON-DROP-EMPTY-OP-V17\0");
    private static final byte[] STATEMENT = ascii("PANGROVA-META-ORIGINAL-PAIMON-DROP-EMPTY-DDL-V17\0");
    private static final byte[] PUBLISHED_OP = ascii("PANGROVA-META-ORIGINAL-PAIMON-DROP-PUBLISHED-OP-V17\0");
    private static final byte[] PUBLISHED_DDL = ascii("PANGROVA-META-ORIGINAL-PAIMON-DROP-PUBLISHED-DDL-V17\0");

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

    public PaimonTableRetirement {
        Objects.requireNonNull(owner);
        Objects.requireNonNull(deadline);
        digestBytes(acceptanceSha256);
        digestBytes(declarationSha256);
        if (authorizationRevision <= 0 || catalogRevision <= 0 || schemaRevision <= 0
                || published.filter(head -> head.appliedRevision() <= schemaRevision).isPresent()
                || uuid.equals(new UUID(0, 0)) || deadline.isAfter(owner.anchor().expiresAt())) {
            throw new IllegalArgumentException("Invalid Paimon retirement identity");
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
            if (published.isPresent()) {
                var head = published.orElseThrow();
                out.writeLong(head.appliedRevision());
                out.writeLong(head.snapshotId());
                out.writeLong(head.reference().getMostSignificantBits());
                out.writeLong(head.reference().getLeastSignificantBits());
                out.write(digestBytes(head.publicationSha256()));
            }
        });
    }

    public String statementSha256() {
        return HexFormat.of().formatHex(hash(published.isPresent() ? PUBLISHED_DDL : STATEMENT, body()));
    }

    SourceAuthorityMutationRequest request(ReadRoute route) {
        var operation = ByteString.copyFrom(hash(published.isPresent() ? PUBLISHED_OP : OPERATION,
                encode(out -> text(out, owner.anchor().executionId(), 128))));
        int kind = published.isPresent() ? SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_DROP_PUBLISHED_VALUE
                : SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_DROP_EMPTY_VALUE;
        var command = SourcePublicationIntentCodec.command(kind, operation, body(), deadline);
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline);
        return published.isPresent() ? request.setPaimonDropPublished(command.envelope()).build()
                : request.setPaimonDropEmpty(command.envelope()).build();
    }
}
