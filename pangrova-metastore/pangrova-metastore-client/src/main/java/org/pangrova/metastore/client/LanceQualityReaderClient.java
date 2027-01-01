package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.protocol.meta.v1.LanceQualitySelection;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One immutable native input for a borrowed quality child, not a foreground SQL authorization. */
public final class LanceQualityReaderClient {
    public enum Stage { COUNTS, SAMPLES }

    /** First observe only the rule's real physical declaration and exact version, never a DATA grant. */
    public record Seed(SourceCatalogIntentCodec.DdlOwner parent, String acceptance, String principal,
            long authorizationRevision, String tenant, String catalog, String schema, String table,
            String incarnation, long catalogRevision, java.util.UUID uuid, String childExecution, long childToken,
            long ruleId, long ruleRevision, Stage stage, String expressionSha256, Optional<String> writeFingerprint) {
        public Seed {
            Objects.requireNonNull(parent);
            Objects.requireNonNull(uuid);
            Objects.requireNonNull(stage);
            Objects.requireNonNull(writeFingerprint);
            if (uuid.equals(new java.util.UUID(0,0)) || authorizationRevision<=0 || catalogRevision<=0
                    || childToken<=0 || ruleId<=0 || ruleRevision<ruleId || parent.anchor().executionId().equals(childExecution)) {
                throw new IllegalArgumentException("Invalid original Lance quality preflight");
            }
            digestBytes(acceptance);digestBytes(expressionSha256);
            writeFingerprint.ifPresent(SourceCatalogIntentCodec::digestBytes);
        }
        byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out,parent);
                out.write(digestBytes(acceptance));
                text(out,tenant,1024);text(out,principal,1024);
                out.writeLong(authorizationRevision);
                text(out,tenant,1024);text(out,catalog,1024);text(out,schema,1024);text(out,table,1024);
                text(out,incarnation,128);out.writeLong(catalogRevision);
                out.writeLong(uuid.getMostSignificantBits());out.writeLong(uuid.getLeastSignificantBits());
                text(out,childExecution,128);out.writeLong(childToken);out.writeLong(ruleId);out.writeLong(ruleRevision);
                out.writeByte(stage==Stage.COUNTS?1:2);out.write(digestBytes(expressionSha256));
                out.writeBoolean(writeFingerprint.isPresent());
                if(writeFingerprint.isPresent())out.write(digestBytes(writeFingerprint.orElseThrow()));
            });
        }
        LanceQualitySelection selector() {
            return LanceQualitySelection.newBuilder().setOriginalPreflight(ByteString.copyFrom(body())).build();
        }
        Request bind(SourcePublicationIntentCodec.SourceIdentity source,long version) {
            if (!source.tenant().equals(tenant) || !source.catalog().equals(catalog) || !source.schema().equals(schema)
                    || !source.table().equals(table) || !source.deploymentIncarnation().equals(incarnation)
                    || source.deploymentRevision()!=catalogRevision) throw new SecurityException("Lance quality preflight changed deployment");
            return new Request(parent,acceptance,principal,authorizationRevision,source,version,childExecution,childToken,
                    ruleId,ruleRevision,stage,expressionSha256,writeFingerprint);
        }
    }

    public record Request(SourceCatalogIntentCodec.DdlOwner parent, String acceptance,
            String principal, long authorizationRevision, SourcePublicationIntentCodec.SourceIdentity source,
            long version, String childExecution, long childToken, long ruleId, long ruleRevision,
            Stage stage, String expressionSha256, Optional<String> writeFingerprint) {
        public Request {
            Objects.requireNonNull(parent);
            Objects.requireNonNull(source);
            Objects.requireNonNull(stage);
            Objects.requireNonNull(writeFingerprint);
            if (principal == null || principal.isBlank() || authorizationRevision <= 0 || version <= 0
                    || childExecution == null || childExecution.isBlank()
                    || parent.anchor().executionId().equals(childExecution) || childToken <= 0
                    || ruleId <= 0 || ruleRevision < ruleId) {
                throw new IllegalArgumentException("Invalid original Lance quality child");
            }
            digestBytes(acceptance);
            digestBytes(expressionSha256);
            writeFingerprint.ifPresent(SourceCatalogIntentCodec::digestBytes);
        }
        private int stageTag() { return stage == Stage.COUNTS ? 1 : 2; }
        byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, parent);
                out.write(digestBytes(acceptance));
                text(out, source.tenant(), 1024);
                text(out, principal, 1024);
                out.writeLong(authorizationRevision);
                SourcePublicationIntentCodec.writeSourceIdentity(out, source);
                out.writeLong(version);
                text(out, childExecution, 128);
                out.writeLong(childToken);
                out.writeLong(ruleId);
                out.writeLong(ruleRevision);
                out.writeByte(stageTag());
                out.write(digestBytes(expressionSha256));
                out.writeBoolean(writeFingerprint.isPresent());
                if (writeFingerprint.isPresent()) out.write(digestBytes(writeFingerprint.orElseThrow()));
            });
        }
        byte[] operation() {
            return hash(ascii("PANGROVA-META-LANCE-QUALITY-INPUT-OP-V1\0"), encode(out -> {
                text(out, parent.anchor().executionId(), 128);
                out.writeLong(ruleId);
                out.writeByte(stageTag());
            }));
        }
    }

    public static final class Pin {
        private final Request request;
        private final long revision;
        private final String sha256;

        private Pin(Request request, long revision, ByteString sha) {
            if (revision <= 0 || sha.size() != 32 || sha.equals(ByteString.copyFrom(new byte[32]))) {
                throw new SecurityException("Invalid original Lance quality pin receipt");
            }
            this.request = Objects.requireNonNull(request);
            this.revision = revision;
            this.sha256 = HexFormat.of().formatHex(sha.toByteArray());
        }
        public Request request() { return request; }
        public long revision() { return revision; }
        public String sha256() { return sha256; }
        LanceQualitySelection selector() {
            return LanceQualitySelection.newBuilder().setCanonicalIntent(ByteString.copyFrom(request.body()))
                    .setPinRevision(revision).setPinSha256(ByteString.copyFrom(digestBytes(sha256))).build();
        }
    }

    private final Channel channel;
    private final ReadRoute route;

    LanceQualityReaderClient(Channel channel, ReadRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = Objects.requireNonNull(route);
    }

    public Pin acquire(Request original, Instant deadline, MetaCallDeadline workflow) {
        var id = ByteString.copyFrom(original.operation());
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_LANCE_QUALITY_READER_VALUE,
                id, original.body(), deadline);
        var mutation = SourceAuthorityChecks.original(route, id, command.intentSha256(), deadline)
                .setLanceQualityReader(command.envelope()).build();
        var pin = new SourceMutationCall<Pin>(channel, mutation, receipt -> {
            SourceAuthorityChecks.requireReceipt(mutation, receipt);
            if (!receipt.hasLanceQualityReaderSha256()) {
                throw new IllegalStateException("Missing original Lance quality receipt");
            }
            return new Pin(original, receipt.getAppliedRevision(), receipt.getLanceQualityReaderSha256());
        }, reason -> { throw new SecurityException("Original Lance quality reader refused: " + reason); }, null)
                .mutate(deadline, workflow);
        if (pin == null) throw new IllegalStateException("Unconfirmed original Lance quality acquisition");
        return pin;
    }
}
