package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Map;
import java.util.Optional;

/** Loads only explicitly qualified retirement settings from the Coordinator's trusted deployment. */
record CoordinatorNativeIndexRetirementDeployment(
        VerifiedRole proof, NativeIndexOutputConfiguration geometry, String credentialRef,Optional<Path> metaDelegate) {
    CoordinatorNativeIndexRetirementDeployment {
        proof.requireNativeIndexRetirement(TrustedNativeIndexRetirement.configurationSha256(geometry, credentialRef));
    }

    static Optional<CoordinatorNativeIndexRetirementDeployment> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--native-index-retirement-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--native-index-retirement-release");
        var settings = VerifiedRoleDeployment.argument(args, "--native-index-retirement-settings");
        var delegate = VerifiedRoleDeployment.argument(args, "--native-index-retirement-meta-delegate");
        if (key.isEmpty() && release.isEmpty() && settings.isEmpty() && delegate.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Index retirement requires three independent explicit deployment paths");
        }
        var proof = VerifiedRoleDeployment.verifiedNativeIndexRetirement(
                key.orElseThrow(), release.orElseThrow(), coordinator);
        var loaded = NativeIndexDeploymentInputs.readSettings(settings.orElseThrow());
        return Optional.of(new CoordinatorNativeIndexRetirementDeployment(
                proof, loaded.geometry(), loaded.credentialRef(),delegate));
    }

    /** Admin may deliver a rotated public delegation after the real process has enrolled.
     * Merely measuring release artifacts never permits opening an object-store credential. */
    org.pangrova.metastore.client.NativeIndexRetirementDelegate authorization(
            org.pangrova.protocol.meta.v1.ReadRoute route,org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment holder,
            java.time.Instant deadline)throws IOException {
        var file=metaDelegate.orElseThrow(()->new SecurityException("No enrolled Meta retirement delegation"));
        var grant=NativeIndexDeploymentInputs.readTypedSettings(file,Grant.class);
        String configuration=TrustedNativeIndexRetirement.configurationSha256(geometry,credentialRef);
        if(!geometry.tenant().equals(grant.tenant())||!geometry.root().equals(grant.root())||!configuration.equals(grant.configuration()))
            throw new SecurityException("Retirement delegate selected another release or storage geometry");
        var encoded=new org.pangrova.metastore.client.NativeIndexRetirementDelegate(route,grant.policy(),grant.tenant(),grant.root(),configuration,
                grant.coordinator(),grant.incarnation(),grant.certificate(),grant.enrollment(),java.time.Instant.parse(grant.start()),
                java.time.Instant.parse(grant.end()),bytes(grant.signer()),bytes(grant.signature()),com.google.protobuf.ByteString.copyFrom(proof.nativeIndexRetirementSigner(configuration)),
                com.google.protobuf.ByteString.copyFrom(proof.nativeIndexRetirementPayload(configuration)),
                com.google.protobuf.ByteString.copyFrom(proof.nativeIndexRetirementSignature(configuration)),proof.acceptance().acceptanceSha256());
        encoded.require(route,holder,geometry.tenant(),deadline);
        return encoded;
    }

    record Grant(String policy,String tenant,String root,String configuration,String coordinator,String incarnation,
            String certificate,long enrollment,String start,String end,String signer,String signature){}
    private static com.google.protobuf.ByteString bytes(String base64){
        byte[] raw=java.util.Base64.getDecoder().decode(base64);
        if(!java.util.Base64.getEncoder().encodeToString(raw).equals(base64))throw new IllegalArgumentException("Noncanonical retirement proof");
        return com.google.protobuf.ByteString.copyFrom(raw);
    }
    Map<String, String> resolveCredential(String requestedRef, SecretResolver resolver) {
        if (!credentialRef.equals(requestedRef)) {
            throw new IllegalArgumentException("Unexpected Native index retirement credential reference");
        }
        return NativeIndexDeploymentInputs.resolve(resolver, geometry.tenant(), requestedRef);
    }
}
