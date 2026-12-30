package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.metastore.api.ImmutableRootRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.PolicyInstall;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.ReserveOriginalObservation;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.WitnessOriginalBytes;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * Finite, independently selected exact native originals. This object cannot install native custody.
 */
@Internal
public final class NativeOriginReadPlan {
    private static final long MAX_EVIDENCE = 128L * 1024 * 1024;
    private static final String SIGNED_POLICY =
            "PANGROVA-META-ORIGINAL-SIGNED-NATIVE-PROOF-POLICY-V17\0";
    private static final String SIGNED_ORIGIN =
            "PANGROVA-META-ORIGINAL-SIGNED-NATIVE-NAMESPACE-V17\0";
    private final PolicyInstall original;
    private final long revision;
    private final String rootUri;
    private final List<ObjectRef> objects;
    private final boolean historical;

    private NativeOriginReadPlan(
            PolicyInstall original,
            long revision,
            String rootUri,
            List<ObjectRef> objects,
            boolean historical) {
        this.original = original;
        this.revision = revision;
        this.rootUri = rootUri;
        this.objects = List.copyOf(objects);
        this.historical = historical;
    }

    public String proofRoot() {
        return rootUri;
    }

    public String scopeSha256() {
        return objects.get(0).revision().scopeSha256();
    }

    public List<ObjectRef> exactObjects() {
        return objects;
    }

    static NativeOriginReadPlan fromObserved(PolicyInstall value, long rev) throws IOException {
        if (!(value.action() instanceof ReserveOriginalObservation reserve)) throw invalid();
        var policy = value.originalPolicy();
        var origin = reserve.originalOrigin();
        String root;
        try (var in = input(policy.canonicalOriginalWire().toByteArray(), SIGNED_POLICY)) {
            // Both directory routes and their epochs have already been authenticated on the Meta
            // reader cut.
            for (int route = 0; route < 2; route++) {
                for (int field = 0; field < 3; field++) frame(in, 128);
                in.skipNBytes(3 * Long.BYTES);
            }
            in.skipNBytes(32);
            root =
                    StandardCharsets.UTF_8
                            .newDecoder()
                            .decode(java.nio.ByteBuffer.wrap(frame(in, 4096)))
                            .toString();
            String scope = digest(in), exclusive = digest(in);
            if (!scope.equals(policy.original().revision().scopeSha256())
                    || !exclusive.equals(value.exclusiveNamespaceSha256())) throw invalid();
        }
        var provider = StorageObjectScope.requireRemoteProvider(root);
        if (root.endsWith("/")
                || !policy.original()
                        .revision()
                        .matchesLocation(
                                root + "/native-policy/" + value.policySha256() + ".bin",
                                policy.original().revision().sizeBytes())) {
            throw invalid();
        }
        var list = new ArrayList<ObjectRef>(6);
        list.add(policy.original());
        list.add(origin.original());
        boolean history;
        try (var in = input(origin.canonicalOriginalWire().toByteArray(), SIGNED_ORIGIN)) {
            frame(in, 128);
            digest(in);
            long owners = in.readLong();
            if (owners <= 0 || owners > 1_048_576) throw invalid();
            list.add(ImmutableRootRefCodec.readObject(in));
            list.add(ImmutableRootRefCodec.readObject(in));
            digest(in);
            long names = in.readLong();
            list.add(ImmutableRootRefCodec.readObject(in));
            var tag = in.readUnsignedByte();
            history = tag == 2;
            if (tag == 1 && names != 0 || tag == 2 && names <= 0 || tag != 1 && tag != 2)
                throw invalid();
            if (history) {
                var custody =
                        ImmutableRootRefCodec.decode(
                                frame(in, ImmutableRootRef.MAX_ROOT_REF_BYTES),
                                new ImmutableRootRef.Limits(
                                        1024 * 1024,
                                        Long.MAX_VALUE,
                                        ImmutableRootRef.MANAGED_NATIVE_FEATURES));
                if (custody.rootType() != ImmutableRootRef.RootType.NATIVE_PHYSICAL_NAME_CUSTODY
                        || !(custody.owner()
                                instanceof ImmutableRootRef.NativePhysicalNamesOwner owner)
                        || !owner.exclusiveNamespaceSha256()
                                .equals(value.exclusiveNamespaceSha256())
                        || custody.memberCount() != names) throw invalid();
                list.add(custody.object());
            }
            in.skipNBytes(2 * 64L);
            if (in.read() != -1) throw invalid();
        }
        var kinds = List.of("signed-proof", "owner-roster", "provider-authority", "complete-names");
        for (int i = 1; i < list.size(); i++) {
            var ref = list.get(i);
            var r = ref.revision();
            ref.requireLimit(i == 1 ? 64L * 1024 : MAX_EVIDENCE);
            if (r.provider() != provider
                    || !r.scopeSha256().equals(policy.original().revision().scopeSha256()))
                throw invalid();
            if (i <= kinds.size()) {
                var path =
                        root
                                + "/native-origin/"
                                + kinds.get(i - 1)
                                + "/"
                                + ref.contentSha256()
                                + ".bin";
                if (!r.matchesLocation(path, r.sizeBytes())) throw invalid();
            } else if (!r.objectKey()
                    .startsWith(
                            java.net.URI.create(root).getPath().substring(1)
                                    + "/native-name-custody/")) {
                throw invalid();
            }
        }
        return new NativeOriginReadPlan(value, rev, root, list, history);
    }

    /**
     * The SDK reader must return the separately observed whole-version hash, not the expected hash.
     */
    @FunctionalInterface
    public interface OriginalReader {
        String read(ObjectRef expected) throws IOException;
    }

    public PolicyInstall witnessOriginalBytes(
            long maxTotal, Runnable requireCurrent, OriginalReader reader) throws IOException {
        long total = 0;
        for (var object : objects) total = Math.addExact(total, object.revision().sizeBytes());
        if (total <= 0 || total > maxTotal)
            throw new IOException("Frozen native inventory exceeds the observer budget");
        requireCurrent.run();
        for (var object : objects) {
            requireCurrent.run();
            if (!Sha256Digests.equalSha256(reader.read(object), object.contentSha256())) {
                throw new IOException("Independent read did not verify the original native object");
            }
        }
        requireCurrent.run();
        var operation = ManagedFormatIntentCodec.inspectionOperation(original);
        var body =
                SourceCatalogIntentCodec.encode(
                        out -> {
                            out.write(operation.toByteArray());
                            for (int i = 0; i < 5; i++)
                                ImmutableRootRefCodec.writeObject(out, objects.get(i));
                            out.writeBoolean(historical);
                            if (historical) ImmutableRootRefCodec.writeObject(out, objects.get(5));
                        });
        var witness =
                SourceCatalogIntentCodec.hash(
                        SourceCatalogIntentCodec.ascii(
                                "PANGROVA-META-NATIVE-ORIGINAL-BYTE-WITNESS-V17\0"),
                        body);
        return new PolicyInstall(
                original.administratorCertificateSha256(),
                original.administratorEnrollmentRevision(),
                original.originalPolicy(),
                original.policySha256(),
                original.exclusiveNamespaceSha256(),
                new WitnessOriginalBytes(
                        HexFormat.of().formatHex(operation.toByteArray()),
                        revision,
                        HexFormat.of().formatHex(witness)));
    }

    private static byte[] frame(DataInputStream in, int maximum) throws IOException {
        int n = in.readUnsignedShort();
        if (n < 1 || n > maximum) throw invalid();
        byte[] b = new byte[n];
        in.readFully(b);
        return b;
    }

    private static String digest(DataInputStream in) throws IOException {
        byte[] b = new byte[32];
        in.readFully(b);
        return HexFormat.of().formatHex(b);
    }

    private static DataInputStream input(byte[] bytes, String marker) throws IOException {
        var d = new DataInputStream(new ByteArrayInputStream(bytes));
        var prefix = marker.getBytes(StandardCharsets.US_ASCII);
        if (!java.util.Arrays.equals(prefix, d.readNBytes(prefix.length))) throw invalid();
        return d;
    }

    private static IOException invalid() {
        return new IOException("Noncanonical or misrouted original native qualification");
    }
}
