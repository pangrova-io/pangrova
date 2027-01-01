package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.Arrays;

import static org.pangrova.metastore.client.MaterializationInputCodec.frame;
import static org.pangrova.metastore.client.MaterializationInputCodec.text;

/** Original applied dependency evidence. Only an independent Worker selection may supply this envelope. */
@Internal
public record MaterializationDependencyEvidence(ByteString reader, ByteString row, long pin, long publication,
        ByteString fieldsSha256, ByteString membershipSha256, ByteString membership, String root) {
    public static MaterializationDependencyEvidence decode(ByteString raw) throws IOException {
        if (raw.isEmpty() || raw.size() > 64 * 1024) throw invalid();
        try (var in = new DataInputStream(raw.newInput())) {
            if (!Arrays.equals(in.readNBytes(4), new byte[]{'M', 'D', 'I', '1'})) throw invalid();
            var result = new MaterializationDependencyEvidence(frame(in, 16 * 1024), frame(in, 32 * 1024),
                    in.readLong(), in.readLong(), digest(in), digest(in), frame(in, 32 * 1024), text(in, 4096));
            if (in.read() != -1 || result.publication <= 0 || result.pin <= result.publication) throw invalid();
            return result;
        }
    }

    private static ByteString digest(DataInputStream in) throws IOException {
        var bytes = new byte[32];
        in.readFully(bytes);
        if (Arrays.equals(bytes, new byte[32])) throw invalid();
        return ByteString.copyFrom(bytes);
    }

    private static IOException invalid() {
        return new IOException("Invalid original materialization dependency evidence");
    }
}
