package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.meta.v1.ManagedPaimonQueryReader;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One dedicated foreground read pin; a Dataset hold, unowned SQL name or request hash is not a grant. */
public final class PaimonQueryReaderClient {
    private final Channel channel;
    private final ReadRoute route;
    PaimonQueryReaderClient(Channel channel, ReadRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = Objects.requireNonNull(route);
    }

    public record Request(DdlOwner owner, String acceptance, String actor, String tenant, long authorizationRevision,
            String catalog, String incarnation, long catalogRevision, String schema, String table, UUID uuid, long snapshot) {
        public Request {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(uuid);
            digestBytes(acceptance);
            if (authorizationRevision <= 0 || catalogRevision <= 0 || snapshot <= 0
                    || uuid.equals(new UUID(0, 0))) throw new IllegalArgumentException("Invalid Paimon reader identity");
        }

        private void name(DataOutputStream out) throws IOException {
            text(out, tenant, 1024); text(out, catalog, 256); text(out, schema, 256); text(out, table, 256);
        }

        byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptance));
                text(out, tenant, 1024);
                text(out, actor, 1024);
                out.writeLong(authorizationRevision);
                name(out);
                text(out, incarnation, 128);
                out.writeLong(catalogRevision);
                out.writeLong(uuid.getMostSignificantBits()); out.writeLong(uuid.getLeastSignificantBits());
                out.writeLong(snapshot);
            });
        }

        byte[] operation() {
            return hash(ascii("PANGROVA-META-PAIMON-READER-OP-V17\0"), encode(out -> {
                text(out, owner.anchor().executionId(), 128);
                name(out);
                out.writeLong(snapshot);
            }));
        }
    }

    /** Only a confirmed source mutation can issue this selector. */
    public static final class Pin {
        private final Request request;
        private final long revision;
        private final String sha256;
        private Pin(Request original, long revision, ByteString digest) {
            if (revision <= 0 || digest.size() != 32 || digest.equals(ByteString.copyFrom(new byte[32]))) {
                throw new IllegalArgumentException("Invalid original Paimon reader receipt");
            }
            this.request = original;
            this.revision = revision;
            this.sha256 = HexFormat.of().formatHex(digest.toByteArray());
        }
        public Request request() { return request; }
        public long revision() { return revision; }
        public String sha256() { return sha256; }

        @Override public boolean equals(Object other) {
            return other instanceof Pin pin && revision == pin.revision
                    && request.equals(pin.request) && sha256.equals(pin.sha256);
        }

        @Override public int hashCode() { return Objects.hash(request, revision, sha256); }

        ManagedPaimonQueryReader selector() {
            return ManagedPaimonQueryReader.newBuilder().setCanonicalIntent(ByteString.copyFrom(request.body()))
                    .setPinRevision(revision).setPinSha256(ByteString.copyFrom(digestBytes(sha256))).build();
        }
    }

    public Pin acquire(Request original, Instant deadline, MetaCallDeadline workflow) {
        var id = ByteString.copyFrom(original.operation());
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_READER_VALUE,
                id, original.body(), deadline);
        var mutation = SourceAuthorityChecks.original(route, id, command.intentSha256(), deadline)
                .setPaimonReader(command.envelope()).build();
        var pin = new SourceMutationCall<Pin>(channel, mutation, receipt -> {
            SourceAuthorityChecks.requireReceipt(mutation, receipt);
            if (!receipt.hasPaimonReaderSha256()) throw new IllegalStateException("Missing Paimon read pin receipt");
            return new Pin(original, receipt.getAppliedRevision(), receipt.getPaimonReaderSha256());
        }, reason -> { throw new SecurityException("Paimon query reader refused: " + reason); }, null)
                .mutate(deadline, workflow);
        if (pin == null) throw new IllegalStateException("Unconfirmed Paimon query reader acquisition");
        return pin;
    }
}
