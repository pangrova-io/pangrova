package org.pangrova.governance.api.lineage;

import org.pangrova.common.crypto.Sha256Digests;

/** Run-specific evidence for consumed retained media; not a Dataset version or a storage locator. */
public record ExternalMediaInputReadReceipt(String mediaRootSha256, String orderedSlicesSha256) {
    public ExternalMediaInputReadReceipt {
        Sha256Digests.requireSha256(mediaRootSha256, "external media lineage root");
        Sha256Digests.requireSha256(orderedSlicesSha256, "external media lineage slices");
    }

    /** Media receipts can only accompany an original stable manifest identity. */
    public void requireSnapshot(SourceSnapshot source) {
        if (source == null || source.connectorId() != null || !Sha256Digests.isSha256Hex(source.identity())) {
            throw new IllegalArgumentException("External media lineage requires its original Dataset manifest version");
        }
    }
}
