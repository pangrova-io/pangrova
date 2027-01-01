package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.protocol.meta.v1.ManagedPaimonQueryReader;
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

/** Exact original borrowed quality child acquisition; never a general Paimon read or write grant. */
public final class PaimonQualityReaderClient {
    public enum Stage { COUNTS, SAMPLES }

    public record Request(PaimonQueryReaderClient.Request original, String childExecution, long childToken,
            long ruleId, long ruleRevision, Stage stage, String expressionSha256, Optional<String> writeFingerprint) {
        public Request {
            Objects.requireNonNull(original);
            Objects.requireNonNull(stage);
            Objects.requireNonNull(writeFingerprint);
            if (childExecution == null || childExecution.isBlank()
                    || original.owner().anchor().executionId().equals(childExecution)
                    || childToken <= 0 || ruleId <= 0 || ruleRevision < ruleId) {
                throw new IllegalArgumentException("Invalid original Paimon quality child");
            }
            digestBytes(expressionSha256);
            writeFingerprint.ifPresent(SourceCatalogIntentCodec::digestBytes);
        }
        int stageTag() { return stage == Stage.COUNTS ? 1 : 2; }
        byte[] body() {
            return encode(out -> {
                out.write(original.body());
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
            return hash(ascii("PANGROVA-META-PAIMON-QUALITY-INPUT-OP-V1\0"), encode(out -> {
                text(out, original.owner().anchor().executionId(), 128);
                out.writeLong(ruleId);
                out.writeByte(stageTag());
            }));
        }
    }

    public record Pin(Request request, long revision, String sha256) {
        public Pin {
            Objects.requireNonNull(request);
            digestBytes(sha256);
            if (revision <= 0 || sha256.equals("0".repeat(64))) throw new IllegalArgumentException("Invalid original quality hold");
        }
        ManagedPaimonQueryReader selector() {
            return ManagedPaimonQueryReader.newBuilder().setCanonicalIntent(ByteString.copyFrom(request.body()))
                    .setPinRevision(revision).setPinSha256(ByteString.copyFrom(digestBytes(sha256))).build();
        }
    }

    private final Channel channel;
    private final ReadRoute route;

    PaimonQualityReaderClient(Channel channel, ReadRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = Objects.requireNonNull(route);
    }

    public Pin acquire(Request original, Instant deadline, MetaCallDeadline workflow) {
        var id = ByteString.copyFrom(original.operation());
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_QUALITY_READER_VALUE,
                id, original.body(), deadline);
        var mutation = SourceAuthorityChecks.original(route, id, command.intentSha256(), deadline)
                .setPaimonQualityReader(command.envelope()).build();
        var pin = new SourceMutationCall<Pin>(channel, mutation, receipt -> {
            SourceAuthorityChecks.requireReceipt(mutation, receipt);
            if (!receipt.hasPaimonQualityReaderSha256()) throw new IllegalStateException("Missing original Paimon quality receipt");
            return new Pin(original, receipt.getAppliedRevision(), HexFormat.of().formatHex(receipt.getPaimonQualityReaderSha256().toByteArray()));
        }, reason -> { throw new SecurityException("Original Paimon quality reader refused: " + reason); }, null)
                .mutate(deadline, workflow);
        if (pin == null) throw new IllegalStateException("Unconfirmed original Paimon quality acquisition");
        return pin;
    }
}
