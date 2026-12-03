package org.pangrova.ai.worker.blob;

import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner;

/** AI FILE references share exactly the same Worker-local capability signer as managed Stage copies. */
public final class TenantCapabilitySigner {
    private final ManagedFileCapabilitySigner signer;

    TenantCapabilitySigner(byte[] masterKey) {
        signer = new ManagedFileCapabilitySigner(masterKey);
    }

    /** Decodes and validates externally resolved cluster key material. */
    public static byte[] decodeBase64Secret(String resolvedSecret) {
        return ManagedFileCapabilitySigner.decodeBase64Secret(resolvedSecret);
    }

    String sign(String tenantScope, String mimeType, long size, String checksum) {
        return signer.sign(new BlobObjectId(tenantScope, checksum, size), mimeType);
    }

    void destroy() { signer.close(); }
}
