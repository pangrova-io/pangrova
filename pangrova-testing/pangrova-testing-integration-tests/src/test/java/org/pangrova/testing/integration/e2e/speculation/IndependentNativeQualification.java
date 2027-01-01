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
    private Installation installed;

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

    static void renew(IndependentLocalProcesses processes, NativeProofRoles roles,
            String catalog, String writer, String observer) throws Exception {
        var meta = processes.stageAuthority().meta();
        meta.nativeRelease().replaceWriter(meta, processes, roles, catalog, writer, observer);
    }

    private Input deployment(IndependentLocalProcesses processes, NativeProofRoles roles, String catalog)
            throws Exception {
        var binding = processes.catalogBinding(catalog);
        var args = processes.nativeSdkArguments().toArray(String[]::new);
        var artifact = processes.nativeCoordinatorArtifact();
        var iceberg = VerifiedSdkWriteDeployment.coordinator(OriginalSdkWriter.ICEBERG_112, args, artifact).orElseThrow();
        var paimon = VerifiedSdkWriteDeployment.coordinator(OriginalSdkWriter.PAIMON_211, args, artifact).orElseThrow();
        if (!iceberg.qualification().supports(binding, ProcessSecurityAuthority.TENANT)
                || !iceberg.qualification().nativeInventorySha256().equals(paimon.qualification().nativeInventorySha256())) {
            throw refused();
        }
        return new Input(catalog, binding.getCatalogIncarnationId(), binding.getCatalogRevision(),
                binding.getConfigurationFingerprint().getDigest().toByteArray(), roles, publicKey(),
                HEX.parseHex(iceberg.acceptanceSha256()), HEX.parseHex(paimon.acceptanceSha256()));
    }

    private synchronized void allocate(ProcessMetaAuthority meta, IndependentLocalProcesses processes,
            NativeProofRoles roles, String catalog, String writer, String observer) throws Exception {
        if (started || !"minio".equals(roles.account()) || writer.equals(observer)) throw refused();
        started = true;
        var input = deployment(processes, roles, catalog);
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
        var result = meta.nativeQualification(writer, observer, new Request(4, input, copies, signatures));
        result.requireNext(reserved);
        if (result.applied <= observed) throw refused();
        installed = new Installation(input, result, List.copyOf(copies), issuer, witness, operator,
                policyOperator, policy, exclusive);
    }

    private record Installation(Input input, Result receipt, List<Original> originals, byte[] writer,
            byte[] observer, byte[] operator, byte[] grant, byte[] policy, byte[] exclusive) {}

    private synchronized void replaceWriter(ProcessMetaAuthority meta, IndependentLocalProcesses processes,
            NativeProofRoles roles, String catalog, String writer, String observer) throws Exception {
        var previous = installed;
        if (previous == null || previous.input.roles != roles || !previous.input.catalog.equals(catalog)) throw refused();
        var input = deployment(processes, roles, catalog);
        var issuer = certificate(processes.nativeCoordinatorIdentity(writer).certificateChain());
        var witness = certificate(processes.nativeCoordinatorIdentity(observer).certificateChain());
        if (!previous.input.incarnation.equals(input.incarnation) || previous.input.revision != input.revision
                || !Arrays.equals(previous.input.fingerprint, input.fingerprint)
                || !Arrays.equals(previous.input.iceberg, input.iceberg) || !Arrays.equals(previous.input.paimon, input.paimon)
                || !Arrays.equals(previous.observer, witness) || Arrays.equals(issuer, previous.writer)
                || Arrays.equals(issuer, witness) || Arrays.equals(issuer, previous.receipt.admin)) throw refused();
        for (var original : previous.originals) roles.requireOriginal(original.revision, original.body);
        // Command 95 is a one-shot sequence. A lost response cannot start another issuance.
        installed = null;
        var old = new Prior(previous.policy, previous.exclusive, previous.grant);
        var approved = meta.nativeQualification(writer, observer,
                new Request(5, input, List.of(), List.of(), old));
        approved.requireNext(previous.receipt);
        byte[] policy = approved.values.get(0), custody = approved.values.get(3);
        if (!Arrays.equals(approved.values.get(1), previous.operator)
                || !Arrays.equals(approved.values.get(2), previous.grant)
                || custody.length != 32 || Arrays.equals(custody, new byte[32])) throw refused();
        requireScope(policy, input, issuer, witness, previous.exclusive);
        int actor = policy.length - 2 * 72;
        if (previous.policy.length != policy.length || actor <= 0
                || !Arrays.equals(previous.policy, 0, actor, policy, 0, actor)
                || !Arrays.equals(previous.policy, actor + 72, policy.length, policy, actor + 72, policy.length)) {
            throw refused();
        }
        byte[] ownership = body("NATIVE-PROOF-OWNERSHIP", policy);
        byte[] signature = sign(ownership);
        var replacement = publish(roles, "native-policy/" + Sha256Digests.sha256Hex(ownership) + ".bin",
                body("ORIGINAL-SIGNED-NATIVE-PROOF-POLICY", policy, previous.operator, previous.grant,
                        input.releaseKey, signature));
        var result = meta.nativeQualification(writer, observer,
                new Request(6, input, List.of(replacement), List.of(custody, signature), old));
        result.requireNext(approved);
        if (result.applied <= previous.receipt.applied) throw refused();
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

    private record Input(String catalog, String incarnation, long revision, byte[] fingerprint, NativeProofRoles roles,
            byte[] releaseKey, byte[] iceberg, byte[] paimon) {
        void write(DataOutputStream out) throws IOException {
            out.writeUTF(ProcessSecurityAuthority.TENANT);
            out.writeUTF(ProcessSecurityAuthority.USER);
            out.writeUTF(catalog);
            out.writeUTF(incarnation);
            out.writeLong(revision);
            out.write(fingerprint);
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

    private record Prior(byte[] policy, byte[] exclusive, byte[] grant) {}

    record Request(int step, Input input, List<Original> originals, List<byte[]> signatures, Prior prior) {
        Request(int step, Input input, List<Original> originals, List<byte[]> signatures) {
            this(step, input, originals, signatures, null);
        }

        void write(DataOutputStream out) throws IOException {
            out.writeByte(step);
            input.write(out);
            if (step == 5 || step == 6) {
                out.writeInt(prior.policy.length);
                out.write(prior.policy);
                out.write(prior.exclusive);
                out.write(prior.grant);
                if (step == 6) {
                    for (var value : signatures) out.write(value);
                    out.writeUTF(originals.get(0).revision.versionId());
                }
                return;
            }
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
            if (step < 1 || step > 6 || revision <= 0 || (step <= 2 || step == 5 ? applied != 0 : applied <= revision)
                    || count != (step == 1 ? 3 : step == 2 ? 6 : step == 5 ? 4 : 0)) throw refused();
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
