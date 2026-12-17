package org.pangrova.client.http;

import org.pangrova.common.client.dataset.DatasetBlobWindow;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.util.Base64;
import java.util.Set;

/** Exact public Blob window response; no paths, leases or fallback data are valid here. */
final class DatasetBlobWire {
    private static final Set<String> FIELDS = Set.of("manifestSha256", "sourceManifestSha256", "isNull",
            "sizeBytes", "dataBase64");

    private DatasetBlobWire() {}

    static int responseLimit(DatasetBlobWindow requested) {
        return 4 * ((requested.length() + 2) / 3) + 1024;
    }

    static DatasetClient.RetainedBlobCell read(byte[] body, String expectedManifest, DatasetBlobWindow requested) {
        try {
            int base64Bound = 4 * ((requested.length() + 2) / 3);
            if (body.length > responseLimit(requested)) throw invalid();
            var node = DatasetMetadataWire.tree(body);
            DatasetMetadataWire.requireFields(node, FIELDS);
            String manifest = DatasetMetadataWire.text(node.get("manifestSha256"));
            String source = DatasetMetadataWire.text(node.get("sourceManifestSha256"));
            if (!Sha256Digests.equalSha256(expectedManifest, manifest) || !Sha256Digests.isSha256Hex(source)
                    || !node.get("isNull").isBoolean()) {
                throw invalid();
            }
            var size = node.get("sizeBytes");
            var data = node.get("dataBase64");
            if (node.get("isNull").booleanValue()) {
                if (!size.isNull() || !data.isNull() || requested.offset() != 0 || requested.length() != 0) {
                    throw invalid();
                }
                return new DatasetClient.RetainedBlobCell(source, null, null);
            }
            long bytes = DatasetMetadataWire.exactLong(size);
            if (!requested.fits(bytes) || !data.isTextual() || data.textValue().length() != base64Bound) {
                throw invalid();
            }
            var encoded = data.textValue();
            var decoded = Base64.getDecoder().decode(encoded);
            if (decoded.length != requested.length() || !Base64.getEncoder().encodeToString(decoded).equals(encoded)) {
                throw invalid();
            }
            return new DatasetClient.RetainedBlobCell(source, bytes, encoded);
        } catch (IOException | IllegalArgumentException failure) {
            throw invalid();
        }
    }

    private static org.pangrova.common.client.exception.PangrovaProtocolException invalid() {
        return DatasetReadWire.invalid("Invalid retained Dataset Blob response");
    }
}
