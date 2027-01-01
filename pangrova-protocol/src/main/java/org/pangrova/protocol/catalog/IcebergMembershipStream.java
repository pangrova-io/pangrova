package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.text.Utf8Order;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.DigestInputStream;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.TreeMap;

/** Complete stream of the SDK-selected exact revisions; no implicit membership grant and no provider fallback. */
@Internal
public final class IcebergMembershipStream {
    /** Maximum archive admitted for full independent SDK semantic re-open, not a general streaming limit. */
    public static final long MAX_SDK_ARCHIVE_BYTES = 64L * 1024 * 1024;
    private static final int MAGIC = 0x50494d31; // PIM1, big endian
    private static final int MAX_TEXT = 8192;
    private IcebergMembershipStream() {}

    /** The native stable identity and fingerprint must come from the same accepted, authorized history cut. */
    public record Header(CatalogObjectMembership.Scope scope, String stableTableSha256, String fingerprint,
            long snapshot, long sequence, String membershipSha256, long count) {
        public Header {
            if (!Sha256Digests.isSha256Hex(stableTableSha256) || !Sha256Digests.isSha256Hex(fingerprint)
                    || !Sha256Digests.isSha256Hex(membershipSha256) || snapshot <= 0 || sequence <= 0
                    || count <= 0 || count > IcebergCatalogPublication.MAX_MEMBERS) {
                throw new IllegalArgumentException("Incomplete original Iceberg membership stream header");
            }
        }
        void encode(DataOutputStream out) throws IOException {
            out.writeInt(MAGIC);text(out,scope.namespaceId());text(out,scope.tableRoot());sha(out,stableTableSha256);
            sha(out,fingerprint);out.writeLong(snapshot);out.writeLong(sequence);sha(out,membershipSha256);out.writeLong(count);
        }
        static Header read(DataInputStream in) throws IOException {
            if (in.readInt()!=MAGIC) throw new IOException("Not an original Iceberg membership stream");
            return new Header(new CatalogObjectMembership.Scope(text(in),text(in)),sha(in),sha(in),in.readLong(),in.readLong(),sha(in),in.readLong());
        }
    }

    /** The source cut, not a table property or object listing, supplies this exact signed policy owner. */
    public record Namespace(String rootUri, String providerScopeSha256, String exclusiveNamespaceSha256,
            String signedPolicySha256, ExactObjectRevision signedPolicy, String signedPolicyObjectSha256) {
        public Namespace {
            var provider = StorageObjectScope.requireRemoteProvider(rootUri);
            var root = java.net.URI.create(rootUri);
            if (root.getPath().length() < 2 || rootUri.endsWith("/")
                    || !Sha256Digests.isSha256Hex(providerScopeSha256)
                    || !Sha256Digests.isSha256Hex(exclusiveNamespaceSha256)
                    || !Sha256Digests.isSha256Hex(signedPolicySha256)
                    || !Sha256Digests.isSha256Hex(signedPolicyObjectSha256)
                    || signedPolicy.provider() != provider || signedPolicy.sizeBytes() <= 0
                    || signedPolicy.sizeBytes() > 8192 || !signedPolicy.scopeSha256().equals(providerScopeSha256)
                    || !signedPolicy.matchesLocation(rootUri + "/native-policy/" + signedPolicySha256 + ".bin", signedPolicy.sizeBytes())) {
                throw new IllegalArgumentException("Invalid original native proof namespace");
            }
        }

        public void requireDisjoint(CatalogObjectMembership.Scope scope) {
            var root = java.net.URI.create(rootUri);
            var data = java.net.URI.create(scope.tableRoot());
            boolean sameRoute = root.getScheme().equals(data.getScheme())
                    && root.getHost().equalsIgnoreCase(data.getHost());
            if (providerScopeSha256.equals(scope.namespaceId()) && !sameRoute
                    || sameRoute && (root.getPath().equals(data.getPath())
                        || root.getPath().startsWith(data.getPath() + "/")
                        || data.getPath().startsWith(root.getPath() + "/"))) {
                throw new IllegalArgumentException("Native proof and table storage are not disjoint");
            }
        }
    }

    /** Selected only by the proof namespace owner. The data and proof object roots are not interchangeable. */
    public record Original(Header header, Namespace namespace, ExactObjectRevision proofObject, String objectSha256) {
        public Original {
            requireArchive(header.scope(), header.stableTableSha256(), header.fingerprint(),
                    namespace, proofObject, objectSha256);
        }
    }

    /** Same immutable source cut as Original when the actual SDK sequence is first learned from the verified archive. */
    public record SnapshotArchive(CatalogObjectMembership.Scope scope, String stableTableSha256, String fingerprint,
            long snapshot, String membershipSha256, long count, Namespace namespace, ExactObjectRevision proofObject,
            String objectSha256) {
        public SnapshotArchive {
            if (snapshot <= 0 || count <= 0 || count > IcebergCatalogPublication.MAX_MEMBERS
                    || !Sha256Digests.isSha256Hex(membershipSha256)) {
                throw new IllegalArgumentException("Invalid native snapshot membership selection");
            }
            requireArchive(scope, stableTableSha256, fingerprint, namespace, proofObject, objectSha256);
        }

        private boolean matches(Header actual) {
            return scope.equals(actual.scope()) && stableTableSha256.equals(actual.stableTableSha256())
                    && fingerprint.equals(actual.fingerprint()) && snapshot == actual.snapshot()
                    && membershipSha256.equals(actual.membershipSha256()) && count == actual.count();
        }
    }

    private static void requireArchive(CatalogObjectMembership.Scope scope, String stable, String fingerprint,
            Namespace namespace, ExactObjectRevision proofObject, String objectSha256) {
        namespace.requireDisjoint(scope);
        String uri = namespace.rootUri() + "/native-membership/" + stable + "/" + fingerprint + ".bin";
        if (!Sha256Digests.isSha256Hex(stable) || !Sha256Digests.isSha256Hex(fingerprint)
                || !Sha256Digests.isSha256Hex(objectSha256) || proofObject.sizeBytes() <= 0
                || proofObject.sizeBytes() > 64L * 1024 * 1024 * 1024
                || !proofObject.scopeSha256().equals(namespace.providerScopeSha256())
                || !proofObject.matchesLocation(uri, proofObject.sizeBytes())) {
            throw new IllegalArgumentException("Invalid original native membership version or namespace");
        }
    }

    /** Encode directly from independently verified SDK output. This method does not reserve, upload or publish. */
    public static Header write(IcebergCatalogPublication.Retained source,String stableTableSha256,OutputStream out) throws IOException {
        var plan=source.plan();
        var rows=new TreeMap<String,CatalogObjectMembership.Receipt>(Utf8Order::compareUnsigned);
        for (var e:source.members().entrySet()) {
            if (!e.getKey().equals(e.getValue().uri())) throw new IllegalArgumentException("Foreign Iceberg membership key");
            rows.put(e.getKey(),e.getValue());
        }
        var seal=CatalogObjectMembership.retained(plan.scope(),rows.values().iterator());
        if (!seal.digest(plan.scope()).equals(source.digest())) throw new IllegalArgumentException("Changed SDK receipt inventory");
        var head=new Header(plan.scope(),stableTableSha256,plan.fingerprint(),source.snapshot(),source.sequence(),source.digest(),rows.size());
        var data=new DataOutputStream(out);head.encode(data);
        for (var r:rows.values()) {text(data,r.uri());text(data,r.version());data.writeLong(r.bytes());sha(data,r.sha256());}
        return head;
    }

    /** Return the exact match only AFTER the whole version, complete ordered roster, count and both digests verify.
     * The caller must use the authorized provider's original revision, and must check that its policy is still live. */
    public static Optional<CatalogObjectMembership.Receipt> find(Original expected,ExactObjectRevision opened,
            String uri, InputStream source,Runnable requireCurrent) throws IOException {
        return find(expected.proofObject(), expected.objectSha256(), expected.header()::equals,
                opened, uri, source, requireCurrent);
    }

    /** The original SDK sequence is accepted only after authenticating the entire exact-version archive. */
    public static Optional<CatalogObjectMembership.Receipt> find(SnapshotArchive expected, ExactObjectRevision opened,
            String uri, InputStream source, Runnable requireCurrent) throws IOException {
        return find(expected.proofObject(), expected.objectSha256(), expected::matches,
                opened, uri, source, requireCurrent);
    }

    /** Materialize only a bounded original SDK parent roster, after (not during) its independent full-stream proof. */
    public static java.util.Map<String,CatalogObjectMembership.Receipt> original(SnapshotArchive expected,
            ExactObjectRevision opened,long sequence,InputStream source,Runnable requireCurrent) throws IOException {
        if(sequence<=0 || expected.count()>IcebergCatalogPublication.MAX_MEMBERS || opened.sizeBytes()>MAX_SDK_ARCHIVE_BYTES)
            throw new IOException("Original SDK parent exceeds bounded commit enrollment");
        var members=new java.util.LinkedHashMap<String,CatalogObjectMembership.Receipt>();
        verify(expected.proofObject(),expected.objectSha256(),h->expected.matches(h) && h.sequence()==sequence,
                opened,null,source,requireCurrent,members);
        return java.util.Map.copyOf(members);
    }
    private static Optional<CatalogObjectMembership.Receipt> find(ExactObjectRevision expectedRevision,
            String expectedSha, java.util.function.Predicate<Header> expectedHeader, ExactObjectRevision opened,
            String uri, InputStream source, Runnable requireCurrent) throws IOException {
        return verify(expectedRevision,expectedSha,expectedHeader,opened,uri,source,requireCurrent,null);
    }
    private static Optional<CatalogObjectMembership.Receipt> verify(ExactObjectRevision expectedRevision,
            String expectedSha, java.util.function.Predicate<Header> expectedHeader, ExactObjectRevision opened,
            String uri, InputStream source, Runnable requireCurrent,java.util.Map<String,CatalogObjectMembership.Receipt> all) throws IOException {
        if (!expectedRevision.equals(opened)) throw new SecurityException("Incorrect native proof version or route");
        var hash=Sha256Digests.sha256();
        var limit=new Bounded(source,opened.sizeBytes());var in=new DataInputStream(new DigestInputStream(limit,hash));
        requireCurrent.run();
        final Header h=Header.read(in);
        if(!expectedHeader.test(h)) throw new SecurityException("Different table, snapshot, or write identity");
        var cursor=new Iterator<CatalogObjectMembership.Receipt>() {
            long n;CatalogObjectMembership.Receipt found;
            public boolean hasNext(){return n<h.count();}
            public CatalogObjectMembership.Receipt next(){
                if (!hasNext()) throw new NoSuchElementException();
                if ((n++&255)==0) requireCurrent.run();
                try {
                    var r=new CatalogObjectMembership.Receipt(h.scope().namespaceId(),text(in),text(in),in.readLong(),sha(in));
                    if(all!=null && all.putIfAbsent(r.uri(),r)!=null) throw new IOException("Duplicate original SDK parent member");
                    if(uri!=null && uri.equals(r.uri()))found=r;return r;
                } catch(IOException malformed){throw new UncheckedIOException(malformed);}
            }
        };
        final CatalogObjectMembership verified;
        try {verified=CatalogObjectMembership.retained(h.scope(),cursor);} catch(UncheckedIOException bad){throw bad.getCause();}
        if(limit.remaining!=0||source.read()!=-1 || verified.objectCount(h.scope())!=h.count()
                || !Sha256Digests.equalSha256(verified.digest(h.scope()),h.membershipSha256())
                || !Sha256Digests.equalSha256(HexFormat.of().formatHex(hash.digest()),expectedSha)) {
            throw new IOException("Incomplete or altered original Iceberg proof stream");
        }
        requireCurrent.run();return Optional.ofNullable(cursor.found);
    }
    private static final class Bounded extends InputStream {
        final InputStream source;long remaining;
        Bounded(InputStream source,long remaining){this.source=source;this.remaining=remaining;}
        @Override public int read()throws IOException{if(remaining==0)return -1;int got=source.read();if(got<0)throw new EOFException();remaining--;return got;}
        @Override public int read(byte[] b,int off,int len)throws IOException{
            if(len==0)return 0;if(remaining==0)return -1;
            int got=source.read(b,off,(int)Math.min(remaining,len));if(got<=0)throw new EOFException();remaining-=got;return got;
        }
    }
    private static void text(DataOutputStream out,String s)throws IOException{
        var b=StandardCharsets.UTF_8.newEncoder().encode(java.nio.CharBuffer.wrap(s));if(b.remaining()<1||b.remaining()>MAX_TEXT)throw new IOException("Invalid member text");
        out.writeShort(b.remaining());byte[] bytes=new byte[b.remaining()];b.get(bytes);out.write(bytes);
    }
    private static String text(DataInputStream in)throws IOException{
        int n=in.readUnsignedShort();if(n<1||n>MAX_TEXT)throw new IOException("Invalid member text");return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(take(in,n))).toString();
    }
    private static byte[] take(DataInputStream in,int n)throws IOException{var b=in.readNBytes(n);if(b.length!=n)throw new EOFException();return b;}
    private static void sha(DataOutputStream out,String hex)throws IOException{out.write(HexFormat.of().parseHex(hex));}
    private static String sha(DataInputStream in)throws IOException{return HexFormat.of().formatHex(take(in,32));}
}
