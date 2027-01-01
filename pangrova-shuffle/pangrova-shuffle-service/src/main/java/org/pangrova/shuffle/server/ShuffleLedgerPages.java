package org.pangrova.shuffle.server;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.ReadShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ShuffleCustodyPage;
import org.pangrova.protocol.shuffle.codec.ShuffleEvidencePages;

/** Published inventory pages, separate from the Coordinator's read evidence. */
final class ShuffleLedgerPages {
    private final String query;
    private final MetaShuffleClient client;
    private final ShuffleEvidencePages pages = new ShuffleEvidencePages();

    ShuffleLedgerPages(MetaShuffleClient client, String query) {
        this.query = query;
        this.client = client;
    }

    ByteString stage(byte[] payload) {
        return pages.stage(ByteString.copyFrom(payload), (digest, page) -> client.apply(out -> {
            out.writeByte(3);
            MetaShuffleClient.text(out, query);
            MetaShuffleClient.framed(out, page.toByteArray());
        }));
    }

    byte[] read(ByteString root) {
        return pages.read(root, key -> client.read(ReadShuffleCustodyRequest.newBuilder()
                .setPage(ShuffleCustodyPage.newBuilder().setQueryId(query).setSha256(key))).getPage()).toByteArray();
    }
}
