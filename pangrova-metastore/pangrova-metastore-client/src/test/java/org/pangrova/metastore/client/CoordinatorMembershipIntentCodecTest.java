package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorBeginDrain;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorRegister;
import org.pangrova.protocol.meta.v1.CoordinatorRegistration;
import org.pangrova.protocol.meta.v1.CoordinatorRenew;
import org.pangrova.protocol.meta.v1.CoordinatorRetire;

import java.util.Arrays;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Independent actual Rust membership_command_tests golden from the identical four original intent fixtures. */
final class CoordinatorMembershipIntentCodecTest {
    @Test
    void originalFourRustActionDigestsAndRegistrationMatchExactly() {
        byte[] cert = new byte[32];
        Arrays.fill(cert, (byte) 1);
        var identity = CoordinatorProcessIdentity.newBuilder().setCoordinatorId("coordinator")
                .setIncarnation("one").build();
        var registration = CoordinatorRegistration.newBuilder().setIdentity(identity).setHost("host")
                .setHttpPort(8080).build();
        var fence = CoordinatorProcessFence.newBuilder().setIdentity(identity).setGeneration(1).setToken(1);
        var base = CoordinatorMembershipMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("operation"))
                .setOriginalCertificateSha256(ByteString.copyFrom(cert)).setOriginalEnrollmentRevision(11)
                .setAbsoluteDeadline(AnchorInstant.newBuilder().setEpochSecond(30).setNano(0));
        assertEquals("f07da5510b4bae8d1a4b035c2395f940940b71dbeab78e6de9940b86a4615f2e",
                hex(CoordinatorMembershipIntentCodec.registrationSha256(registration)));
        var register = base.clone().setRegister(CoordinatorRegister.newBuilder().setRegistration(registration)
                .setLeaseMillis(5000)).build();
        assertEquals("33fc1d5c918c3fa82bdb8cb2078051bfc0c20d226f18fd777661bb9bcce7af1d",
                hex(CoordinatorMembershipIntentCodec.intentSha256(register)));
        assertEquals("70f1838a03138b42ccfe9641228d3285d2d1f8e58a1a47403b532ef539cb769e",
                hex(CoordinatorMembershipIntentCodec.intentSha256(base.clone().setRenew(
                        CoordinatorRenew.newBuilder().setExpected(fence).setLeaseMillis(5000)).build())));
        assertEquals("0d1a1f25e4d21c1ca088af707faf10a2b3b1e3c5b9f528af7a2566e9c86aeb84",
                hex(CoordinatorMembershipIntentCodec.intentSha256(base.clone().setBeginDrain(
                        CoordinatorBeginDrain.newBuilder().setExpected(fence)).build())));
        assertEquals("20aa3e9e7bc5056f3ec54979ad1e82ddca75f7d1553a8ad55c79c014ffc69607",
                hex(CoordinatorMembershipIntentCodec.intentSha256(base.clone().setRetire(
                        CoordinatorRetire.newBuilder().setExpected(fence)).build())));
        assertNotEquals(CoordinatorMembershipIntentCodec.intentSha256(register),
                CoordinatorMembershipIntentCodec.intentSha256(register.toBuilder().setOriginalEnrollmentRevision(12).build()));
        assertThrows(IllegalArgumentException.class, () -> CoordinatorMembershipIntentCodec.intentSha256(
                register.toBuilder().clearOriginalEnrollmentRevision().build()));
        assertThrows(IllegalArgumentException.class, () -> CoordinatorMembershipIntentCodec.registrationSha256(
                registration.toBuilder().setCapabilities("").build()));
    }

    private static String hex(ByteString bytes) {
        return HexFormat.of().formatHex(bytes.toByteArray());
    }
}
