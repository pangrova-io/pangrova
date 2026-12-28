package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/** One exact provider version and whole-object digest. This identity carries no publication authority. */
@Internal
public final class TransferObject {
    private final ObjectRef original;

    public TransferObject(ExactObjectRevision revision, String contentSha256) {
        this(new ObjectRef(revision, contentSha256));
    }

    /** Restore only an explicitly recorded immutable version, never an inferred current version. */
    public static TransferObject recorded(TransferTarget target, String versionId) {
        return new TransferObject(target.target().acknowledged(versionId), target.contentSha256());
    }

    private TransferObject(ObjectRef original) {
        this.original = original;
    }

    static TransferObject decode(byte[] bytes, long limit) throws IOException {
        return new TransferObject(ImmutableRootRefCodec.decodeObject(bytes, limit));
    }

    static TransferObject read(DataInputStream input) throws IOException {
        return new TransferObject(ImmutableRootRefCodec.readObject(input));
    }

    void encodeTo(DataOutputStream output) throws IOException {
        ImmutableRootRefCodec.writeObject(output, original);
    }

    ObjectRef reference() { return original; }
    public ExactObjectRevision revision() { return original.revision(); }
    public String versionId() { return revision().versionId(); }
    public String contentSha256() { return original.contentSha256(); }

    @Override public boolean equals(Object other) {
        return other instanceof TransferObject transfer && original.equals(transfer.original);
    }

    @Override public int hashCode() { return original.hashCode(); }
    @Override public String toString() { return "TransferObject[REDACTED]"; }
}
