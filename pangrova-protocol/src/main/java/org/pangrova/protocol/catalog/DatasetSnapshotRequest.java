package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

/** Domain-separated original HTTP Dataset snapshot selection, before any physical plan is chosen. */
public final class DatasetSnapshotRequest {
    private DatasetSnapshotRequest() { }

    public static String fingerprint(String tenant, String catalog, String schema, String name,
            long version, String manifest) {
        if (version <= 0 || !Sha256Digests.isSha256Hex(manifest)) {
            throw new IllegalArgumentException("Invalid Dataset snapshot version or manifest");
        }
        byte[] original = HexFormat.of().parseHex(manifest);
        if (java.util.Arrays.equals(original, new byte[32])) {
            throw new IllegalArgumentException("Empty Dataset snapshot manifest");
        }
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            out.writeInt(0x44535231); // DSR1, distinct from the bounded Blob Flight range identity.
            for (String part : List.of(tenant, catalog, schema, name)) {
                byte[] utf8 = part.getBytes(StandardCharsets.UTF_8);
                if (part.isBlank() || !part.equals(part.strip()) || part.equals("*") || utf8.length > 1024
                        || part.chars().anyMatch(Character::isISOControl)
                        || !part.equals(new String(utf8, StandardCharsets.UTF_8))) {
                    throw new IllegalArgumentException("Invalid Dataset snapshot identity");
                }
                out.writeShort(utf8.length);
                out.write(utf8);
            }
            out.writeLong(version);
            out.write(original);
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
