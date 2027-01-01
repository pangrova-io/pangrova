package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.server.bootstrap.VerifiedSdkWriteDeployment;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.*;
import java.security.cert.CertificateFactory;
import java.util.*;

/**
 * One release key per isolated MinIO fleet. The bootstrap process owns the operator
 * key. The independent observer performs both of the real SDK inspections.
 */
final class IndependentNativeQualification {
    private static final HexFormat HEX = HexFormat.of();
    private final KeyPair release;
    private boolean started;

    IndependentNativeQualification() throws GeneralSecurityException {
        release = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    byte[] releaseSha256() {
        return Sha256Digests.sha256().digest(publicKey());
    }

    private byte[] publicKey() {
        byte[] encoded = release.getPublic().getEncoded();
        return Arrays.copyOfRange(encoded, encoded.length - 32, encoded.length);
    }

    static void install(IndependentLocalProcesses processes, NativeProofRoles roles,
            String catalog, String writer, String observer) throws Exception {
        var meta = processes.stageAuthority().meta();
        meta.nativeRelease().allocate(meta, processes, roles, catalog, writer, observer);
    }

    private synchronized void allocate(ProcessMetaAuthority meta, IndependentLocalProcesses processes,
            NativeProofRoles roles, String catalog, String writer, String observer) throws Exception {
        if (started || !"minio".equals(roles.account()) || writer.equals(observer)) throw refused();
        started = true;
        var args = processes.nativeSdkArguments().toArray(String[]::new);
        var artifact = processes.nativeCoordinatorArtifact();
        var iceberg = VerifiedSdkWriteDeployment.coordinator(OriginalSdkWriter.ICEBERG_112, args, artifact).orElseThrow();
        var paimon = VerifiedSdkWriteDeployment.coordinator(OriginalSdkWriter.PAIMON_211, args, artifact).orElseThrow();
        var input = new Input(catalog, roles, publicKey(), HEX.parseHex(iceberg.acceptanceSha256()),
                HEX.parseHex(paimon.acceptanceSha256()));
        byte[] issuer = certificate(processes.nativeCoordinatorIdentity(writer).certificateChain());
        byte[] witness = certificate(processes.nativeCoordinatorIdentity(observer).certificateChain());
        var plan = meta.nativeQualification(writer, observer, new Request(1, input, List.of(), List.of()));
        if (plan.step != 1 || Arrays.equals(issuer, witness) || Arrays.equals(plan.admin, issuer)
                || Arrays.equals(plan.admin, witness)) throw refused();
        List<Original> copies = new ArrayList<>();
        var kinds = List.of("owner-roster", "provider-authority", "complete-names");
        for (int i = 0; i < kinds.size(); i++) {
            var raw = plan.values.get(i);
            copies.add(publish(roles, relative(kinds.get(i), raw), raw));
        }
        var authorization = meta.nativeQualification(writer, observer, new Request(2, input, copies, List.of()));
        authorization.requireNext(plan);
        var v = authorization.values;
        byte[] origin = v.get(0), policy = v.get(1), exclusive = v.get(2);
        byte[] operator = v.get(3), originOperator = v.get(4), policyOperator = v.get(5);
        if (operator.length != 32 || exclusive.length != 32 || Arrays.equals(operator, input.releaseKey)
                || originOperator.length != 64 || policyOperator.length != 64) throw refused();
        requireScope(policy, input, issuer, witness, exclusive);
        byte[] originRelease = sign(body("ORIGINAL-NATIVE-COMPLETE-NAMESPACE", origin));
        byte[] ownership = body("NATIVE-PROOF-OWNERSHIP", policy);
        byte[] policyRelease = sign(ownership);
        String policySha = Sha256Digests.sha256Hex(ownership);
        var originBytes = body("ORIGINAL-SIGNED-NATIVE-NAMESPACE", origin, originOperator, originRelease);
        var signedOrigin = publish(roles, relative("signed-proof", originBytes), originBytes);
        var signedPolicy = publish(roles, "native-policy/" + policySha + ".bin",
                body("ORIGINAL-SIGNED-NATIVE-PROOF-POLICY", policy, operator, policyOperator,
                        input.releaseKey, policyRelease));
        copies.add(signedOrigin);
        copies.add(signedPolicy);
        var signatures = List.of(originOperator, originRelease, policyOperator, policyRelease);
        var reserved = meta.nativeQualification(writer, observer, new Request(3, input, copies, signatures));
        reserved.requireNext(authorization);
        long observed = NativeQualificationWitness.observe(processes, HEX.formatHex(witness),
                HEX.formatHex(reserved.admin), reserved.revision, policySha, HEX.formatHex(exclusive),
                signedPolicy, signedOrigin, reserved.applied);
        var installed = meta.nativeQualification(writer, observer, new Request(4, input, copies, signatures));
        installed.requireNext(reserved);
        if (installed.applied <= observed) throw refused();
    }

    private static String relative(String kind, byte[] raw) {
        return "native-origin/" + kind + "/" + Sha256Digests.sha256Hex(raw) + ".bin";
    }

    private static Original publish(NativeProofRoles roles, String relative, byte[] raw) throws IOException {
        var ref = roles.putOriginal(relative, raw);
        if (ref.provider() != StorageType.S3 || !ref.scopeSha256().equals(roles.proofScope())
                || !ref.objectKey().equals("native-proof/" + relative) || ref.sizeBytes() != raw.length
                || ref.versionId().isBlank() || "null".equals(ref.versionId())) throw refused();
        roles.requireOriginal(ref, raw);
        return new Original(ref, raw);
    }

    /** Parse the scoped policy tail before the release key ever signs a message. */
    private static void requireScope(byte[] body, Input expected, byte[] writer, byte[] witness,
            byte[] exclusive) throws IOException {
        try (var in = new DataInputStream(new ByteArrayInputStream(body))) {
            for (int i = 0; i < 2; i++) {
                for (int id = 0; id < 3; id++) in.skipNBytes(in.readUnsignedShort());
                in.skipNBytes(24);
            }
            in.skipNBytes(32);
            var root = bytes(in, in.readUnsignedShort());
            if (!Arrays.equals(root, expected.roles.proofRoot().getBytes(StandardCharsets.UTF_8))) throw refused();
            for (var digest : List.of(HEX.parseHex(expected.roles.proofScope()), exclusive,
                    expected.iceberg, expected.paimon)) {
                if (!Arrays.equals(digest, bytes(in, 32))) throw refused();
            }
            for (var leaf : List.of(writer, witness)) {
                if (!Arrays.equals(leaf, bytes(in, 32))) throw refused();
                in.skipNBytes(32);
                if (in.readLong() <= 0) throw refused();
            }
            if (in.read() != -1) throw refused();
        }
    }

    private static byte[] certificate(Path chain) throws Exception {
        try (var input = Files.newInputStream(chain)) {
            var leaf = CertificateFactory.getInstance("X.509").generateCertificate(input);
            return Sha256Digests.sha256().digest(leaf.getEncoded());
        }
    }

    private byte[] sign(byte[] message) throws GeneralSecurityException {
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(release.getPrivate());
        signer.update(message);
        return signer.sign();
    }

    private static byte[] body(String domain, byte[]... values) {
        var out = new ByteArrayOutputStream();
        out.writeBytes(("PANGROVA-META-" + domain + "-V17\0").getBytes(StandardCharsets.US_ASCII));
        for (byte[] value : values) out.writeBytes(value);
        return out.toByteArray();
    }

    record Original(ExactObjectRevision revision, byte[] body) {}

    private record Input(String catalog, NativeProofRoles roles, byte[] releaseKey, byte[] iceberg, byte[] paimon) {
        void write(DataOutputStream out) throws IOException {
            out.writeUTF(ProcessSecurityAuthority.TENANT);
            out.writeUTF(ProcessSecurityAuthority.USER);
            out.writeUTF(catalog);
            out.write(releaseKey);
            out.write(iceberg);
            out.write(paimon);
            for (boolean proof : new boolean[]{true, false}) {
                out.writeUTF(proof ? roles.proofRoot() : roles.dataRoot());
                out.write(HEX.parseHex(proof ? roles.proofScope() : roles.dataScope()));
                out.writeUTF(proof ? roles.proofWriterId() : roles.dataWriterId());
                out.writeUTF(roles.observerId());
                out.write(HEX.parseHex(proof ? roles.proofGuardSha256() : roles.dataGuardSha256()));
            }
        }
    }

    record Request(int step, Input input, List<Original> originals, List<byte[]> signatures) {
        void write(DataOutputStream out) throws IOException {
            out.writeByte(step);
            input.write(out);
            if (step == 1) return;
            for (var o : originals.subList(0, 3)) out.writeUTF(o.revision.versionId());
            if (step == 2) return;
            for (var signature : signatures) out.write(signature);
            for (var o : originals.subList(3, 5)) out.writeUTF(o.revision.versionId());
        }
    }

    record Result(int step, byte[] admin, long revision, long applied, List<byte[]> values) {
        static Result read(DataInputStream in) throws IOException {
            int step = in.readUnsignedByte();
            byte[] admin = bytes(in, 32);
            long revision = in.readLong(), applied = in.readLong();
            int count = in.readUnsignedByte();
            if (step < 1 || step > 4 || revision <= 0 || (step <= 2 ? applied != 0 : applied <= revision)
                    || count != (step == 1 ? 3 : step == 2 ? 6 : 0)) throw refused();
            List<byte[]> values = new ArrayList<>();
            for (int i = 0; i < count; i++) values.add(bytes(in, in.readInt()));
            return new Result(step, admin, revision, applied, List.copyOf(values));
        }

        void requireNext(Result last) throws IOException {
            if (step != last.step + 1 || revision != last.revision || !Arrays.equals(admin, last.admin)) throw refused();
        }
    }

    private static byte[] bytes(DataInputStream in, int n) throws IOException {
        if (n <= 0 || n > 32 * 1024) throw refused();
        byte[] value = new byte[n];
        in.readFully(value);
        return value;
    }

    private static IOException refused() { return new IOException("Unconfirmed original Native proof deployment"); }
}
