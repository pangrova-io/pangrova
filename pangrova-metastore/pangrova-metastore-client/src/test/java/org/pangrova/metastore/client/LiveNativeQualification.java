package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.*;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.util.*;

import static org.pangrova.metastore.client.RustMetaServerWorkerRegistryWatchInteropTest.rawPublic;
import static org.pangrova.metastore.client.RustMetaServerWorkerRegistryWatchInteropTest.sign;
import static org.pangrova.metastore.client.SourceBootstrapWire.*;

/**
 * Isolated Root operator. Rebuild the allocation from the live fixed cut for each step.
 * Only the original, scope-bound operator messages may be signed here. The release key
 * and both storage roles remain outside this process.
 */
final class LiveNativeQualification {
    private static final HexFormat HEX = HexFormat.of();

    private LiveNativeQualification() {}

    static int issue(KeyPair operator, SourceBootstrapCodec.SourcePolicy policy, MetaClient admin,
            byte[] adminLeaf, long adminRev, MetaRoute root, MetaRoute source, MetaClient writerClient,
            CurrentCoordinatorEnrollment writer, CurrentCoordinatorEnrollment observer,
            VerifiedCoordinatorCatalogBaseline baseline, LiveProcessAuthority.NativeStep current,
            DataInputStream requests, DataOutputStream replies) throws Exception {
        int step = current.ordinal();
        String tenant = requests.readUTF(), principal = requests.readUTF(), catalog = requests.readUTF();
        String incarnation = requests.readUTF();
        long revision = requests.readLong();
        String fingerprint = HEX.formatHex(bytes(requests, 32));
        byte[] release = bytes(requests, 32);
        byte[] iceberg = bytes(requests, 32), paimon = bytes(requests, 32);
        var proof = Store.read(requests, "native-proof");
        var data = Store.read(requests, "warehouse");
        if (step < 1 || step > 6 || !Arrays.equals(hash(release), policy.nativeReleaseSignerSha256())
                || Arrays.equals(rawPublic(operator), release) || Arrays.equals(iceberg, paimon)
                || writer.getCertificateSha256().equals(observer.getCertificateSha256())
                || writer.getIdentity().getIncarnation().equals(observer.getIdentity().getIncarnation())
                || !proof.observer.equals(data.observer) || proof.writer.equals(data.writer)
                || Arrays.equals(proof.scope, data.scope) || proof.bucket().equals(data.bucket())) throw refused();
        // Preserve both authenticated Ready expiries and the original catalog cut.
        var end = current.deadline();
        var flow = current.budget();
        flow.requireLive();
        var acl = writerClient.sourceCatalogAuthority(source).readCatalogAcl(tenant, principal,
                Optional.of(new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, catalog, null, null)),
                OptionalLong.empty(), end, flow);
        if (!(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl authorized)
                || !authorized.observation().authorized()) throw refused();
        var deployment = authorized.observation().findCatalog(catalog).orElseThrow();
        var all = baseline.records().stream().map(CatalogCellVerifier::verify)
                .filter(c -> c.nativeFormatOwner().filter(CatalogCellVerifier.NativeFormatOwner::internalMetaManaged).isPresent())
                .toList();
        if (all.size() != 1) throw refused();
        var owner = all.get(0);
        if (!catalog.equals(owner.name()) || !"iceberg".equals(owner.provider())
                || owner.state() != CatalogCellVerifier.CatalogState.ACTIVE
                || owner.use() != CatalogCellVerifier.CatalogUse.SERVING
                || !owner.tenants().equals(List.of(tenant))
                || !incarnation.equals(owner.incarnation()) || revision != owner.descriptorRevision()
                || !fingerprint.equals(owner.configurationFingerprintSha256())
                || !owner.incarnation().equals(deployment.incarnation())
                || owner.descriptorRevision() != deployment.revision()
                || !owner.commitment().equals(ByteString.copyFrom(HEX.parseHex(deployment.descriptorSha256())))) throw refused();
        authorized.requireLive();
        baseline.requireLive();
        var binding = new ByteArrayOutputStream();
        appendRoute(binding, root);
        appendRoute(binding, source);
        binding.writeBytes(policy.commitment());
        if (step >= 5) {
            int length = requests.readInt();
            if (length < 2 * 72 || length > 8192) throw refused();
            byte[] previous = bytes(requests, length), exclusive = bytes(requests, 32);
            byte[] operatorGrant = bytes(requests, 64);
            var check = java.security.Signature.getInstance("Ed25519");
            check.initVerify(operator.getPublic());
            check.update(grant(proof, exclusive));
            if (!check.verify(operatorGrant)) throw refused();
            var next = ownership(binding, proof, exclusive, iceberg, paimon, writer, observer);
            int start = length - 2 * 72;
            // A writer handover changes exactly one NativeSlotActor, never the namespace
            // grant, previously accepted SDKs, storage routes or independent observer.
            if (next.length != length || !Arrays.equals(previous, 0, start, next, 0, start)
                    || !Arrays.equals(previous, start + 72, length, next, start + 72, length)
                    || Arrays.equals(previous, start, start + 32, next, start, start + 32)
                    || Arrays.equals(previous, start + 32, start + 64, next, start + 32, start + 64)
                    || java.nio.ByteBuffer.wrap(previous).getLong(start + 64) >= writer.getEnrollmentRevision()) {
                throw refused();
            }
            String expected = Sha256Digests.sha256Hex(body("META-NATIVE-PROOF-OWNERSHIP", previous));
            var client = admin.sourcePublicationAuthority(source);
            String custody = client.readNativeRenewal(expected, end, flow);
            baseline.requireLive();
            authorized.requireLive();
            flow.requireLive();
            if (step == 5) {
                respond(replies, step, adminLeaf, adminRev, 0, next, rawPublic(operator),
                        operatorGrant, HEX.parseHex(custody));
                return step;
            }
            if (!Arrays.equals(bytes(requests, 32), HEX.parseHex(custody))) throw refused();
            byte[] signed = body("META-ORIGINAL-SIGNED-NATIVE-PROOF-POLICY", next,
                    rawPublic(operator), operatorGrant, release, bytes(requests, 64));
            String nextSha = Sha256Digests.sha256Hex(body("META-NATIVE-PROOF-OWNERSHIP", next));
            var artifact = new SignedArtifact(ByteString.copyFrom(signed),
                    proof.readVersion(requests, "native-policy/" + nextSha + ".bin", signed));
            var input = new PolicyInstall(HEX.formatHex(adminLeaf), adminRev, artifact, nextSha,
                    HEX.formatHex(exclusive), new RefreshPolicy(expected, custody));
            var call = client.originalNativePolicy(input, ManagedFormatIntentCodec.refreshOperation(input), end);
            baseline.requireLive();
            authorized.requireLive();
            respond(replies, step, adminLeaf, adminRev, submit(client, call, flow, adminRev));
            return step;
        }
        var roster = domain("NATIVE-FRESH-SOURCE-OWNERS");
        roster.writeBytes(binding.toByteArray());
        roster.write(1);
        for (String s : List.of(tenant, catalog, owner.incarnation())) frame(roster, utf8(s));
        writeU64(roster, owner.descriptorRevision());
        frame(roster, owner.nativeFormatOwner().orElseThrow().namespaceId().toByteArray());
        roster.writeBytes(HEX.parseHex(owner.verifiedDescriptorReceiptSha256()));
        data.root(roster);
        var control = domain("NATIVE-FRESH-MINIO-PROVIDER-CONTROL");
        control.writeBytes(hash(roster));
        control.writeBytes(writer.getCertificateSha256().toByteArray());
        control.writeBytes(observer.getCertificateSha256().toByteArray());
        control.writeBytes(iceberg);
        control.writeBytes(paimon);
        proof.append(control);
        data.append(control);
        byte[] authority = hash(body("NATIVE-EXCLUSIVE-FRESH-PROVIDER-AUTHORITY", hash(roster), hash(control)));
        byte[] cut = hash(body("NATIVE-EXCLUSIVE-FRESH-ORIGIN-CUT", authority, binding.toByteArray()));
        var names = domain("NATIVE-FRESH-COMPLETE-NAME-ORIGIN");
        names.writeBytes(cut);
        names.write(1);
        writeU64(names, 0);
        if (step == 1) {
            flow.requireLive();
            respond(replies, step, adminLeaf, adminRev, 0, roster.toByteArray(), control.toByteArray(), names.toByteArray());
            return step;
        }
        var allocation = new ByteArrayOutputStream();
        frame(allocation, root.clusterIncarnation());
        allocation.writeBytes(authority);
        writeU64(allocation, 1);
        var objects = new DataOutputStream(allocation);
        ImmutableRootRefCodec.writeObject(objects, proof.original(requests, "owner-roster", roster.toByteArray()));
        ImmutableRootRefCodec.writeObject(objects, proof.original(requests, "provider-authority", control.toByteArray()));
        byte[] exclusive = hash(body("META-ORIGINAL-EXCLUSIVE-NATIVE-ALLOCATION", allocation.toByteArray()));
        var origin = new ByteArrayOutputStream();
        origin.writeBytes(allocation.toByteArray());
        origin.writeBytes(cut);
        writeU64(origin, 0);
        ImmutableRootRefCodec.writeObject(new DataOutputStream(origin),
                proof.original(requests, "complete-names", names.toByteArray()));
        origin.write(1);
        byte[] original = origin.toByteArray();
        byte[] ownershipBytes = ownership(binding, proof, exclusive, iceberg, paimon, writer, observer);
        if (step == 2) {
            flow.requireLive();
            respond(replies, step, adminLeaf, adminRev, 0, original, ownershipBytes, exclusive, rawPublic(operator),
                    sign(operator.getPrivate(), body("META-ORIGINAL-NATIVE-COMPLETE-NAMESPACE", original)),
                    sign(operator.getPrivate(), grant(proof, exclusive)));
            return step;
        }
        // The caller must return both complete originals. Do not regenerate signatures on install.
        byte[] signedOrigin = body("META-ORIGINAL-SIGNED-NATIVE-NAMESPACE", original,
                bytes(requests, 64), bytes(requests, 64));
        byte[] signedPolicy = body("META-ORIGINAL-SIGNED-NATIVE-PROOF-POLICY", ownershipBytes,
                rawPublic(operator), bytes(requests, 64), release, bytes(requests, 64));
        String policySha = Sha256Digests.sha256Hex(body("META-NATIVE-PROOF-OWNERSHIP", ownershipBytes));
        var originArtifact = new SignedArtifact(ByteString.copyFrom(signedOrigin),
                proof.original(requests, "signed-proof", signedOrigin));
        var policyArtifact = new SignedArtifact(ByteString.copyFrom(signedPolicy),
                proof.readVersion(requests, "native-policy/" + policySha + ".bin", signedPolicy));
        var input = new PolicyInstall(HEX.formatHex(adminLeaf), adminRev, policyArtifact, policySha,
                HEX.formatHex(exclusive), step == 3 ? new ReserveOriginalObservation(originArtifact)
                        : new InitialPolicy(originArtifact));
        var client = admin.sourcePublicationAuthority(source);
        var operation = step == 3 ? ManagedFormatIntentCodec.inspectionOperation(input)
                : ManagedFormatIntentCodec.freshInstallOperation(input);
        var call = client.originalNativePolicy(input, operation, end);
        baseline.requireLive();
        authorized.requireLive();
        respond(replies, step, adminLeaf, adminRev, submit(client, call, flow, adminRev));
        return step;
    }

    private static long submit(SourcePublicationAuthorityClient client,
            SourcePublicationAuthorityClient.OriginalCall call, MetaCallDeadline flow, long adminRev) throws IOException {
        var result = client.mutateOrResolve(call, flow);
        if (!(result instanceof SourcePublicationAuthorityClient.Known known)
                || known.receipt().getAppliedRevision() <= adminRev) throw refused();
        return known.receipt().getAppliedRevision();
    }

    private static byte[] grant(Store proof, byte[] exclusive) {
        var grant = domain("META-NATIVE-EXCLUSIVE-NAMESPACE-ALLOCATION");
        proof.root(grant);
        grant.writeBytes(exclusive);
        return grant.toByteArray();
    }

    private static byte[] ownership(ByteArrayOutputStream binding, Store proof, byte[] exclusive, byte[] iceberg,
            byte[] paimon, CurrentCoordinatorEnrollment writer, CurrentCoordinatorEnrollment observer) throws IOException {
        var out = new ByteArrayOutputStream();
        out.writeBytes(binding.toByteArray());
        proof.root(out);
        out.writeBytes(exclusive);
        out.writeBytes(iceberg);
        out.writeBytes(paimon);
        actor(out, writer);
        actor(out, observer);
        return out.toByteArray();
    }

    private static void actor(ByteArrayOutputStream out, CurrentCoordinatorEnrollment enrollment) throws IOException {
        if (!enrollment.hasMemberFence() || !enrollment.getMemberFence().getIdentity().equals(enrollment.getIdentity())
                || enrollment.getEnrollmentRevision() <= 0) throw refused();
        var id = new ByteArrayOutputStream();
        id.write(1); // Coordinator
        frame(id, utf8(enrollment.getIdentity().getCoordinatorId()));
        frame(id, utf8(enrollment.getIdentity().getIncarnation()));
        id.write(0);
        var value = new ByteArrayOutputStream();
        value.writeBytes(enrollment.getCertificateSha256().toByteArray());
        frame(value, id.toByteArray());
        out.writeBytes(enrollment.getCertificateSha256().toByteArray());
        // RootActorProcess has its own immutable revision, distinct from current membership.
        out.writeBytes(hash(envelope(43, enrollment.getEnrollmentRevision(), 64, value.toByteArray())));
        writeU64(out, enrollment.getEnrollmentRevision());
    }

    private record Store(String uri, byte[] scope, String writer, String observer, byte[] guard) {
        static Store read(DataInputStream in, String prefix) throws IOException {
            var s = new Store(in.readUTF(), bytes(in, 32), in.readUTF(), in.readUTF(), bytes(in, 32));
            if (!s.uri.matches("s3://[a-z0-9-]{3,63}/" + prefix)
                    || !s.writer.matches("minio:user:[a-zA-Z0-9_-]{1,64}")
                    || !s.observer.matches("minio:user:[a-zA-Z0-9_-]{1,64}") || s.writer.equals(s.observer))
                throw refused();
            return s;
        }
        String bucket() { return uri.substring(5, uri.indexOf('/', 5)); }
        void root(ByteArrayOutputStream out) {
            frame(out, utf8(uri));
            out.writeBytes(scope);
        }
        void append(ByteArrayOutputStream out) {
            root(out);
            for (String s : List.of("minio", writer, observer)) frame(out, utf8(s));
            out.writeBytes(guard);
        }
        ObjectRef original(DataInputStream in, String kind, byte[] raw) throws IOException {
            return readVersion(in, "native-origin/" + kind + "/" + Sha256Digests.sha256Hex(raw) + ".bin", raw);
        }
        ObjectRef readVersion(DataInputStream in, String relative, byte[] raw) throws IOException {
            String version = in.readUTF();
            if (version.isBlank() || version.length() > 1024 || "null".equals(version)) throw refused();
            var ref = new ExactObjectRevision(StorageType.S3, HEX.formatHex(scope),
                    "native-proof/" + relative, version, raw.length);
            return new ObjectRef(ref, Sha256Digests.sha256Hex(raw));
        }
    }

    private static void respond(DataOutputStream out, int step, byte[] admin, long revision,
            long applied, byte[]... values) throws IOException {
        out.writeByte(step);
        out.write(admin);
        out.writeLong(revision);
        out.writeLong(applied);
        out.writeByte(values.length);
        for (byte[] v : values) {
            out.writeInt(v.length);
            out.write(v);
        }
        out.flush();
    }

    private static byte[] bytes(DataInputStream in, int n) throws IOException {
        var b = new byte[n];
        in.readFully(b);
        return b;
    }
    private static byte[] utf8(String s) { return s.getBytes(StandardCharsets.UTF_8); }
    private static ByteArrayOutputStream domain(String name) {
        var out = new ByteArrayOutputStream();
        out.writeBytes(utf8("PANGROVA-" + name + "-V17\0"));
        return out;
    }
    private static byte[] body(String name, byte[]... parts) {
        var out = domain(name);
        for (byte[] p : parts) out.writeBytes(p);
        return out.toByteArray();
    }
    private static byte[] hash(ByteArrayOutputStream out) { return hash(out.toByteArray()); }
    private static byte[] hash(byte[] bytes) { return Sha256Digests.sha256().digest(bytes); }
    private static IOException refused() { return new IOException("Unconfirmed fresh native MinIO allocation"); }
}
