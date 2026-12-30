package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Observation of an exact original Native snapshot owner. INTENDED is never permission to dispatch. */
@Internal
public record GeneratedSourceHold(Phase phase, String query, String proposal, String target, UUID table,
        long snapshot, String metadata, String owner, long revision) {
    public enum Phase { INTENDED, PINNED, RELEASING, RELEASED }

    public GeneratedSourceHold {
        if (revision <= 0 || snapshot <= 0 || table.equals(new UUID(0, 0))) throw invalid();
        for (var hash : java.util.List.of(proposal, metadata, owner)) {
            if (!Sha256Digests.isSha256Hex(hash) || hash.equals("0".repeat(64))) throw invalid();
        }
    }

    byte[] canonical() {
        return encode(out -> {
            out.writeByte(1);
            out.writeByte(phase.ordinal() + 1);
            text(out, query, 128);
            out.write(digestBytes(proposal));
            text(out, target, 1024);
            out.writeLong(table.getMostSignificantBits());
            out.writeLong(table.getLeastSignificantBits());
            out.writeLong(snapshot);
            out.write(digestBytes(metadata));
            out.write(digestBytes(owner));
        });
    }

    static GeneratedSourceHold decode(ByteString wire, GenerationClient.Submission job, long applied) {
        if (wire.size() > 1536) throw invalid();
        try (var in = new DataInputStream(wire.newInput())) {
            if (in.readUnsignedByte() != 1) throw invalid();
            int state = in.readUnsignedByte();
            if (state < 1 || state > Phase.values().length) throw invalid();
            var pin = new GeneratedSourceHold(Phase.values()[state - 1], text(in, 128), hash(in), text(in, 1024),
                    new UUID(in.readLong(), in.readLong()), in.readLong(), hash(in), hash(in), in.readLong());
            if (in.available() != 0 || pin.revision() > applied
                    || !job.idempotency().equals(GeneratedAppendAdmission.slot(pin.query(), pin.proposal(), pin.target()))
                    || !Arrays.equals(wire.substring(0, wire.size() - Long.BYTES).toByteArray(), pin.canonical())) throw invalid();
            return pin;
        } catch (IOException malformed) {
            throw invalid();
        }
    }

    private static String text(DataInputStream in, int max) throws IOException {
        int length = in.readUnsignedShort();
        if (length == 0 || length > max) throw invalid();
        var bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static String hash(DataInputStream in) throws IOException {
        var bytes = new byte[32];
        in.readFully(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid original generated snapshot hold");
    }
}
