package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.metastore.api.ImmutableRootRef;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergMembershipStream;
import org.pangrova.protocol.meta.v1.IcebergInputObservation;
import org.pangrova.protocol.meta.v1.ReadIcebergInputRequest;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Optional;

/**
 * The bounded original format membership observed at one pinned coordinator read cut. Nothing in
 * this value is a general grant to read an object or to issue native work.
 */
@Internal
public final class IcebergNativeMembershipEvidence {
    private static final byte[] DOMAIN =
            "PANGROVA-META-NATIVE-FORMAT-MEMBERSHIP-V1\0".getBytes(StandardCharsets.US_ASCII);
    private final IcebergMembershipStream.Namespace namespace;
    private final ImmutableRootRef root;
    private final CatalogObjectMembership.Scope scope;
    private final long snapshot;
    private final String closure, slots;

    private IcebergNativeMembershipEvidence(
            IcebergMembershipStream.Namespace namespace,
            ImmutableRootRef root,
            CatalogObjectMembership.Scope scope,
            long snapshot,
            String closure,
            String slots) {
        this.namespace = namespace;
        this.root = root;
        this.scope = scope;
        this.snapshot = snapshot;
        this.closure = closure;
        this.slots = slots;
    }

    public IcebergMembershipStream.Namespace namespace() {
        return namespace;
    }

    public ExactObjectRevision exactRevision() {
        return root.object().revision();
    }

    public String tableRoot() {
        return scope.tableRoot();
    }

    public String originalObjectSha256() {
        return root.object().contentSha256();
    }

    public String originalSdkClosureSha256() {
        return closure;
    }

    public String originalVerifiedSlotsSha256() {
        return slots;
    }

    public String originalMembershipDigest() {return root.semanticRootSha256();}
    public String originalFingerprint() {return root.acceptedSourceSha256();}

    public long originalMemberCount() {
        return root.memberCount();
    }

    static Optional<IcebergNativeMembershipEvidence> select(
            ReadIcebergInputRequest request,
            IcebergInputObservation result,
            ExactObjectRevision metadata)
            throws IOException {
        // Dataset reads carry their own source hold, live read lease, manifest,
        // execution and acceptance. The enclosing decoder matched the full
        // selection before the native inventory can be opened.
        if (!result.hasNativeMembershipEvidence()) {
            if (request.hasDatasetSnapshot()
                    || request.hasMaterializationReader() && result.hasMembershipSha256()) throw invalid();
            return Optional.empty();
        }
        if (!result.hasMembershipSha256()
                || result.hasSignedRosterSha256()
                || result.getMembersCount() != 0
                || !request.hasTableUuid()
                || !request.getTableUuid().equals(result.getTableUuid())
                || !request.hasSnapshot()
                || !request.getSnapshot().equals(result.getSnapshot())
                || result.getSnapshot().getSnapshotId() <= 0
                || !(request.hasSelect() || request.hasMaterializationReader() || request.hasDatasetSnapshot())
                || result.hasRowFilter()
                || result.getColumnsCount() == 0
                || result.getColumnsList().stream().anyMatch(c -> !c.getReadable() || c.hasMask()))
            throw invalid();
        return Optional.of(
                fromAuthorizedSnapshot(
                        result.getNativeMembershipEvidence(),
                        result.getMembershipSha256(),
                        request.getRoute().getScopeId(),
                        result.getTableLocation(),
                        metadata,
                        result.getSnapshot().getSnapshotId()));
    }

    /**
     * Decode only the exact membership of a separately authenticated positive SELECT, Dataset or materialization
     * observation.
     */
    public static IcebergNativeMembershipEvidence fromAuthorizedSnapshot(
            ByteString wire,
            ByteString expectedDigest,
            ByteString sourceScopeId,
            String tableRoot,
            ExactObjectRevision metadata,
            long positiveSnapshot)
            throws IOException {
        if (wire.isEmpty()
                || wire.size() > 32 * 1024
                || expectedDigest.size() != 32
                || sourceScopeId.isEmpty()
                || sourceScopeId.size() > ImmutableRootRef.MAX_SCOPE_BYTES
                || positiveSnapshot <= 0
                || StorageObjectScope.requireRemoteProvider(tableRoot) != metadata.provider())
            throw invalid();
        var sha = Sha256Digests.sha256();
        sha.update(DOMAIN);
        sha.update(wire.asReadOnlyByteBuffer());
        if (!java.security.MessageDigest.isEqual(sha.digest(), expectedDigest.toByteArray()))
            throw invalid();
        try (var in = new DataInputStream(wire.newInput())) {
            String uri =
                    StandardCharsets.UTF_8
                            .newDecoder()
                            .decode(ByteBuffer.wrap(frame(in, 4096)))
                            .toString();
            String scopeHash = digest(in), exclusive = digest(in), policy = digest(in);
            var signed = ImmutableRootRefCodec.readObject(in);
            signed.requireLimit(8192);
            var ns =
                    new IcebergMembershipStream.Namespace(
                            uri,
                            scopeHash,
                            exclusive,
                            policy,
                            signed.revision(),
                            signed.contentSha256());
            var r =
                    ImmutableRootRefCodec.decode(
                            frame(in, ImmutableRootRef.MAX_ROOT_REF_BYTES),
                            new ImmutableRootRef.Limits(
                                    64L * 1024 * 1024 * 1024,
                                    ImmutableRootRef.NativeFormat.ICEBERG.maxMembers(),
                                    ImmutableRootRef.MANAGED_NATIVE_FEATURES));
            String closure = digest(in), slots = digest(in);
            if (in.read() != -1
                    || r.rootType() != ImmutableRootRef.RootType.NATIVE_FORMAT_MEMBERSHIP
                    || !(r.owner() instanceof ImmutableRootRef.ManagedFormatOwner owner)
                    || owner.format() != ImmutableRootRef.NativeFormat.ICEBERG
                    || !owner.scopeId()
                            .equals(new ImmutableRootRef.ScopeId(sourceScopeId.toByteArray()))
                    || !r.object().revision().scopeSha256().equals(scopeHash)
                    || r.object().revision().provider() != signed.revision().provider()
                    || !r.object()
                            .revision()
                            .matchesLocation(
                                    uri
                                            + "/native-membership/"
                                            + owner.stableTableSha256()
                                            + "/"
                                            + r.acceptedSourceSha256()
                                            + ".bin",
                                    r.object().revision().sizeBytes())) throw invalid();
            var product =
                    new IcebergNativeMembershipEvidence(
                            ns,
                            r,
                            new CatalogObjectMembership.Scope(metadata.scopeSha256(), tableRoot),
                            positiveSnapshot,
                            closure,
                            slots);
            ns.requireDisjoint(product.scope);
            return product;
        }
    }

    /**
     * Use the original SDK sequence; this creates no caller-selected snapshot or object identity.
     */
    public IcebergMembershipStream.Original original(long sdkSequence) {
        var owner = (ImmutableRootRef.ManagedFormatOwner) root.owner();
        var header =
                new IcebergMembershipStream.Header(
                        scope,
                        owner.stableTableSha256(),
                        root.acceptedSourceSha256(),
                        snapshot,
                        sdkSequence,
                        root.semanticRootSha256(),
                        root.memberCount());
        return new IcebergMembershipStream.Original(
                header, namespace, root.object().revision(), root.object().contentSha256());
    }

    /**
     * The authenticated original archive supplies its own actual SDK sequence, never the catalog
     * revision.
     */
    public Optional<CatalogObjectMembership.Receipt> find(
            String uri, ExactObjectRevision opened, InputStream original, Runnable current)
            throws IOException {
        return IcebergMembershipStream.find(selected(),opened,uri,original,current);
    }

    public java.util.Map<String,CatalogObjectMembership.Receipt> original(long sequence, ExactObjectRevision opened,
            InputStream stream, Runnable current) throws IOException {
        return IcebergMembershipStream.original(selected(),opened,sequence,stream,current);
    }

    private IcebergMembershipStream.SnapshotArchive selected(){
        var owner = (ImmutableRootRef.ManagedFormatOwner) root.owner();
        return new IcebergMembershipStream.SnapshotArchive(
                        scope,
                        owner.stableTableSha256(),
                        root.acceptedSourceSha256(),
                        snapshot,
                        root.semanticRootSha256(),
                        root.memberCount(),
                        namespace,
                        exactRevision(),
                        originalObjectSha256());

    }

    private static byte[] frame(DataInputStream in, int maximum) throws IOException {
        int n = in.readUnsignedShort();
        if (n < 1 || n > maximum) throw invalid();
        byte[] bytes = new byte[n];
        in.readFully(bytes);
        return bytes;
    }

    private static String digest(DataInputStream in) throws IOException {
        byte[] b = new byte[32];
        in.readFully(b);
        String s = HexFormat.of().formatHex(b);
        if (s.equals("0".repeat(64))) throw invalid();
        return s;
    }

    private static IOException invalid() {
        return new IOException("Unbound private Iceberg membership evidence");
    }
}
