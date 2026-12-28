package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;

import java.io.IOException;

/** Exact immutable upload expectation. The physical transfer still requires a committed fresh START. */
@Internal
public final class TransferTarget {
    private final ObjectTarget expected;

    public TransferTarget(ExactObjectRevision.Target target, String contentSha256) {
        this(new ObjectTarget(target, contentSha256));
    }

    /** Restore the independent fields of an original local custody record. */
    public TransferTarget(StorageType provider, String scopeSha256, String objectKey, long sizeBytes,
            String contentSha256) {
        this(new ExactObjectRevision.Target(provider, scopeSha256, objectKey, sizeBytes), contentSha256);
    }

    private TransferTarget(ObjectTarget expected) {
        this.expected = expected;
    }

    static TransferTarget decode(byte[] bytes, long limit) throws IOException {
        return new TransferTarget(ImmutableRootRefCodec.decodeTarget(bytes, limit));
    }

    byte[] canonicalBytes(long limit) {
        return ImmutableRootRefCodec.encodeTarget(expected, limit);
    }

    public ExactObjectRevision.Target target() { return expected.target(); }
    public StorageType provider() { return target().provider(); }
    public String scopeSha256() { return target().scopeSha256(); }
    public String objectKey() { return target().objectKey(); }
    public long sizeBytes() { return target().sizeBytes(); }
    public String contentSha256() { return expected.contentSha256(); }
    public void requireLimit(long limit) { expected.requireLimit(limit); }

    /** Compare the independent original version and its verified content to the reserved target. */
    public void requireMatches(TransferObject original, long limit) {
        expected.requireMatches(original.reference(), limit);
    }

    @Override public boolean equals(Object other) {
        return other instanceof TransferTarget transfer && expected.equals(transfer.expected);
    }

    @Override public int hashCode() { return expected.hashCode(); }
    @Override public String toString() { return "TransferTarget[REDACTED]"; }
}
