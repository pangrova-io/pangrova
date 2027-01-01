package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import java.io.DataOutputStream;
import java.io.IOException;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Exact original write slot and non-secret route literals. Possessing either grants no read or write. */
@Internal
public final class IndexObjectWrite {
    public static final long MAX_BYTES = 50L * 1024 * 1024;

    private IndexObjectWrite() {}

    public record Slot(String data, String path, long sequence) {
        void append(DataOutputStream out) throws IOException {
            if (sequence < 0 || sequence >= 2048)
                throw new IllegalArgumentException("Invalid scalar object sequence");
            text(out, data, 8192);
            text(out, path, 8192);
            out.writeLong(sequence);
        }
    }

    public record Route(String endpoint, String region, int mode, String encryption, String kms) {
        void append(DataOutputStream out) throws IOException {
            if (mode < 1 || mode > 3)
                throw new IllegalArgumentException("Invalid scalar object addressing mode");
            text(out, endpoint, 1024);
            text(out, region, 256);
            out.writeByte(mode);
            for (String option : java.util.List.of(encryption, kms)) {
                if (option.isEmpty()) out.writeShort(0);
                else text(out, option, 1024);
            }
        }
    }
}
