package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class LanceProtectedReadTest {
    @Test void signedPolicyBindsOriginalSdkParentAndRejectsNoncanonicalRuleBytes() throws Exception {
        var pair=KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var spki=pair.getPublic().getEncoded();
        var route=ReadRoute.newBuilder().setClusterIncarnation(ByteString.copyFromUtf8("cluster"))
                .setGroupId(ByteString.copyFromUtf8("group")).setScopeId(ByteString.copyFromUtf8("system/security-source-publication/v1"))
                .setOwnerEpoch(1).setDirectoryRevision(2).setAuthorityEpoch(3).build();
        var physical="00000000-0000-4000-8000-000000000001";
        var src=new SourcePublicationIntentCodec.SourceIdentity("tenant","lake","default","events",physical,
                "s3://bucket/tables/"+physical+".lance","install-a",1,2,"01".repeat(32));
        var original=new LanceProtectedRead.Specification(route,src,"02".repeat(32),"03".repeat(32),"04".repeat(32),
                HexFormat.of().formatHex(Arrays.copyOfRange(spki,spki.length-32,spki.length)),3,false,
                "05".repeat(32),"06".repeat(32),8,5,java.util.List.of(new LanceProtectedRead.Field(2,"score"),new LanceProtectedRead.Field(7,"id")),new LanceProtectedRead.BigintOperand(7,"id",44),
                Optional.of(new LanceProtectedRead.BigintOperand(2,"score",0)));
        var signer=Signature.getInstance("Ed25519");signer.initSign(pair.getPrivate());signer.update(original.signingBody());
        var signed=new LanceProtectedRead.Signed(original,ByteString.copyFrom(signer.sign()));
        var verified=LanceProtectedRead.Signed.decode(ByteString.copyFrom(signed.canonical()));
        assertEquals(signed,verified);var verify=Signature.getInstance("Ed25519");verify.initVerify(pair.getPublic());
        verify.update(verified.policy().signingBody());assertTrue(verify.verify(verified.signature().toByteArray()));
        assertThrows(IllegalArgumentException.class,()->LanceProtectedRead.Signed.decode(ByteString.copyFrom(
                Arrays.copyOf(signed.canonical(),signed.canonical().length+1))));
        assertThrows(IllegalArgumentException.class,()->new LanceProtectedRead.BigintOperand(7,"id OR true",44));
        var other=new LanceProtectedRead.Specification(route,src,original.schemaSha256(),original.declarationSha256(),original.administratorCertificateSha256(),
                original.operatorPublicKey(),4,false,original.originalFingerprint(),original.originalManifest(),8,5,original.fields(),original.equals(),original.mask());
        assertNotEquals(Sha256Digests.sha256Hex(original.signingBody()),Sha256Digests.sha256Hex(other.signingBody()));
        verify.initVerify(pair.getPublic());verify.update(other.signingBody());assertFalse(verify.verify(signed.signature().toByteArray()));
    }
}
