package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

import java.io.IOException;

/** Decode the original redo frame using the same canonical checks as Coordinator recovery. */
public final class MetaWriteAdmissionFixture {
    private MetaWriteAdmissionFixture() {}

    public static WriteCommitEntry admitted(byte[] prefix, byte[] body, String fingerprint, String query,
            String owner, String process, long fence) throws IOException {
        return MetaWriteFrame.readRedo(prefix, body, fingerprint, query, owner, process, fence).entry();
    }
}
