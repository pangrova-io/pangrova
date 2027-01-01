package org.pangrova.server.coordinator.bootstrap;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.*;

class NativeFreshQualificationMainTest {
    @TempDir Path dir;

    private static String h(char c) {
        return String.valueOf(c).repeat(64);
    }

    private String json(String step, boolean observer, long reserved, long physical) {
        String original =
                "{\"file\":\"/operator/signed.bin\",\"scope\":\""
                        + h('f')
                        + "\",\"key\":\"proof/original.bin\","
                        + "\"version\":\"sdk-original-version\",\"length\":17,\"sha256\":\""
                        + h('e')
                        + "\"}";
        return "{\"version\":1,\"step\":\""
                + step
                + "\",\"deadline\":\"2030-01-01T00:00:00Z\","
                + "\"localCertificateSha256\":\""
                + (observer ? h('b') : h('a'))
                + "\",\"administratorCertificateSha256\":\""
                + h('a')
                + "\",\"administratorEnrollmentRevision\":7,\"policySha256\":\""
                + h('c')
                + "\",\"exclusiveNamespaceSha256\":\""
                + h('d')
                + "\",\"policy\":"
                + original
                + ",\"origin\":"
                + original
                + ",\"reservedAt\":"
                + reserved
                + ",\"physicalAt\":"
                + physical
                + ",\"bytes\":"
                + (observer ? 1024 : 0)
                + ",\"dataAliases\":"
                + (observer ? "[\"warehouse\"]" : "[]")
                + "}";
    }

    private NativeFreshQualificationMain.Request parse(String data) throws IOException {
        return NativeFreshQualificationMain.read(
                Files.writeString(dir.resolve("request.json"), data));
    }

    @Test
    void stagesCannotImpersonateEachOtherOrInventCut() throws IOException {
        assertEquals(
                NativeFreshQualificationMain.Step.RESERVE,
                parse(json("RESERVE", false, 0, 0)).step());
        assertEquals(
                NativeFreshQualificationMain.Step.WITNESS_PHYSICAL,
                parse(json("WITNESS_PHYSICAL", true, 8, 0)).step());
        assertEquals(9, parse(json("WITNESS_ALLOCATION", true, 8, 9)).physicalAt());
        assertEquals(
                NativeFreshQualificationMain.Step.INSTALL,
                parse(json("INSTALL", false, 0, 0)).step());
        for (String raw :
                new String[] {
                    json("WITNESS_ALLOCATION", true, 8, 8),
                    json("WITNESS_PHYSICAL", true, 8, 9),
                    json("WITNESS_ALLOCATION", true, 7, 8),
                    json("WITNESS_PHYSICAL", true, 8, 0).replace(h('b'), h('a')),
                    json("RESERVE", false, 8, 0),
                    json("INSTALL", true, 0, 0),
                    json("WITNESS_PHYSICAL", true, 8, 0).replace("warehouse", "../other")
                }) {
            assertThrows(IOException.class, () -> parse(raw));
        }
    }

    @Test
    void rejectsUnboundedAmbiguousOrIndirectLocalInputs() throws IOException {
        String ok = json("RESERVE", false, 0, 0);
        for (String raw :
                new String[] {
                    ok + " {}",
                    ok.replace("\"version\":1,", "\"version\":1,\"version\":1,"),
                    ok.replace("\"version\":1,", "\"unknown\":1,"),
                    ok.replace("\"reservedAt\":0,", ""),
                    ok + " ".repeat(17 * 1024)
                }) assertThrows(Exception.class, () -> parse(raw));
        var src = Files.writeString(dir.resolve("real.json"), ok);
        var link = Files.createSymbolicLink(dir.resolve("link"), src);
        assertThrows(IllegalArgumentException.class, () -> NativeFreshQualificationMain.read(link));
        assertThrows(
                IllegalArgumentException.class,
                () -> NativeFreshQualificationMain.read(Path.of("request.json")));
    }

    @Test
    void refreshRequiresTheAdministratorAndBothOriginalPreconditions() throws IOException {
        String original = """
                {"version":1,"step":"REFRESH","deadline":"2030-01-01T00:00:00Z",
                 "statusDeadline":"2030-01-01T00:00:00Z",
                 "localCertificateSha256":"%1$s","administratorCertificateSha256":"%1$s",
                 "administratorEnrollmentRevision":7,"policySha256":"%2$s",
                 "exclusiveNamespaceSha256":"%3$s","expectedPolicySha256":"%4$s",
                 "expectedGlobalCustodySha256":"%5$s",
                 "policy":{"file":"/operator/new-policy.bin","scope":"%6$s",
                           "key":"scope/native-policy/%2$s.bin","version":"provider-v2",
                           "length":17,"sha256":"%7$s"}}
                """.formatted(h('a'), h('b'), h('c'), h('d'), h('e'), h('f'), h('1'));
        var path = dir.resolve("renewal.json");
        var request = NativeFreshQualificationMain.readRenewal(Files.writeString(path, original));
        assertEquals(NativeFreshQualificationMain.RenewalStep.REFRESH, request.step());
        assertThrows(IOException.class, () -> NativeFreshQualificationMain.read(path));
        String later = original.replace("statusDeadline\":\"2030", "statusDeadline\":\"2031");
        var status = NativeFreshQualificationMain.readRenewal(
                Files.writeString(path, later.replace("REFRESH", "RESOLVE_REFRESH")));
        assertEquals(NativeFreshQualificationMain.RenewalStep.RESOLVE_REFRESH, status.step());
        assertEquals(request.deadline(), status.deadline());
        assertEquals(request.policy(), status.policy());
        assertEquals(request.expectedPolicySha256(), status.expectedPolicySha256());
        assertEquals(request.expectedGlobalCustodySha256(), status.expectedGlobalCustodySha256());
        for (String invalid : java.util.List.of(
                later,
                original.replaceFirst(h('a'), h('9')),
                original.replace(h('d'), h('b')),
                original.replace(h('e'), h('0')),
                original.replace("expectedPolicySha256", "previous"),
                original.replace("expectedGlobalCustodySha256", "custody"),
                original.replace("REFRESH", "WITNESS_ALLOCATION"),
                original.replace("\"version\":1", "\"version\":1,\"origin\":{}"),
                original.replace("\"version\":1", "\"version\":1,\"version\":1"))) {
            Files.writeString(path, invalid);
            assertThrows(IOException.class, () -> NativeFreshQualificationMain.readRenewal(path));
        }
        Files.writeString(path, json("INSTALL", false, 0, 0));
        assertThrows(IOException.class, () -> NativeFreshQualificationMain.readRenewal(path));
    }

    @Test
    void custodyObservationRejectsMutationsAndAmbiguousPolicies() throws IOException {
        var file = dir.resolve("observation.json");
        var request = """
                {"version":1,"deadline":"2030-01-01T00:00:00Z",
                 "administratorCertificateSha256":"%s","expectedPolicySha256":"%s"}
                """.formatted(h('a'), h('b'));
        assertEquals(h('b'), NativeFreshQualificationMain.readObservation(
                Files.writeString(file, request)).expectedPolicySha256());
        assertThrows(IOException.class, () -> NativeFreshQualificationMain.readRenewal(file));
        for (var invalid : new String[] {
                request.replace(h('b'), h('0')),
                request.replace("00Z", "00.000000001Z"),
                request.replace("{", "{\"step\":\"REFRESH\","),
                request.replace("{", "{\"expectedPolicySha256\":\"" + h('c') + "\",")
        }) {
            Files.writeString(file, invalid);
            assertThrows(IOException.class, () -> NativeFreshQualificationMain.readObservation(file));
        }
    }

    @Test
    void signedArtifactMustMatchTheActualExactVersionAndPhysicalOriginal() throws IOException {
        var file = Files.writeString(dir.resolve("original.bin"), "original");
        var artifact =
                new NativeFreshQualificationMain.Artifact(
                        file.toString(),
                        h('f'),
                        "scope/policy.bin",
                        "provider-v1",
                        8,
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex("original"));
        assertEquals("provider-v1", artifact.read(8).original().revision().versionId());
        Files.writeString(file, "changed!");
        assertThrows(IllegalArgumentException.class, () -> artifact.read(8));
        assertThrows(IllegalArgumentException.class, () -> artifact.read(7));
    }
}
