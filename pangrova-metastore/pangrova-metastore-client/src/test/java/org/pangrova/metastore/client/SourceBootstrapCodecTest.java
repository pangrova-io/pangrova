package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Cross-language canonical artifacts accepted by the production Rust MetaServer. */
final class SourceBootstrapCodecTest {
    private static byte[] fill(int value) { byte[] out = new byte[32]; java.util.Arrays.fill(out, (byte) value); return out; }
    private static String hex(byte[] value) { return HexFormat.of().formatHex(value); }
    private static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }

    @Test
    void semanticDefinitionPurposeIsExplicitAndBoundToTheFramePolicy() {
        var ordinary = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", 15);
        var semantic = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", 31);
        assertEquals(31, semantic.purposeMask());
        assertEquals(false, java.util.Arrays.equals(ordinary.commitment(), semantic.commitment()));
        for (int mask : new int[] {47, 63}) {
            var windows = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask);
            assertEquals(mask, windows.purposeMask());
            assertEquals(false, java.util.Arrays.equals(ordinary.commitment(), windows.commitment()));
            assertEquals(false, java.util.Arrays.equals(semantic.commitment(), windows.commitment()));
        }
        for (int mask : new int[] {15, 31, 47, 63}) {
            var baseline = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask);
            var results = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask | 64);
            assertEquals(mask | 64, results.purposeMask());
            assertEquals(false, java.util.Arrays.equals(baseline.commitment(), results.commitment()));
        }
        for (int mask : new int[] {15, 31, 47, 63, 79, 95, 111, 127}) {
            var baseline = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask);
            var stream = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask | 128);
            assertEquals(mask | 128, stream.purposeMask());
            assertEquals(false, java.util.Arrays.equals(baseline.commitment(), stream.commitment()));
        }
        for (int mask = 15; mask < 256; mask += 16) {
            var baseline = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask);
            var materialization = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask | 256);
            assertEquals(mask | 256, materialization.purposeMask());
            assertEquals(false, java.util.Arrays.equals(baseline.commitment(), materialization.commitment()));
        }
        for (int mask = 15; mask < 512; mask += 16) {
            var baseline = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask);
            var generated = new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask | 512);
            assertEquals(mask | 512, generated.purposeMask());
            assertEquals(false, java.util.Arrays.equals(baseline.commitment(), generated.commitment()));
        }
        for (int mask : new int[] {0, 14, 16, 30, 32, 46, 62, 64, 78, 126, 128, 142, 254, 256, 286,
                510, 512, 526, 1022, 1024, 1039, 65551, -1}) {
            assertThrows(IllegalArgumentException.class,
                    () -> new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", mask));
        }
    }

    @Test
    void importedLanceHistoryRequiresExactDependenciesAndPhysicalKeys() throws Exception {
        var history = LiveLanceTaskRegistration.history();
        var roster = SourceBootstrapCodec.rosterSummary(history);
        assertEquals(27, roster.records());
        for (Row row : history) {
            if (row.cellTag() != 2 && row.cellTag() != 5) continue;
            var changed = new java.util.ArrayList<>(history);
            changed.remove(row);
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(changed));
            var key = row.relativeKey();
            key[key.length - 1] ^= 1;
            changed.add(new Row(key, row.value(), row.cellTag(), false));
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(changed));
            changed.set(changed.size() - 1, changed(row, 10, 8));
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(changed));
            changed.set(changed.size() - 1, changed(row, 19, 3));
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(changed));
        }
    }

    @Test
    void rustManagedCatalogMatchesCompleteRosterAndRequiresTheQualifiedProvider() throws IOException {
        var rows = LiveManagedIcebergCatalog.rows();
        var summary = SourceBootstrapCodec.rosterSummary(rows);
        assertEquals("aa5b8ed7e66ef4b9e0f08e31f081aabb327ce4aea786194f204525e3181c748f", hex(summary.hash()));
        assertEquals(9, summary.records());
        assertEquals(2192, summary.bytes());
        assertEquals(87, summary.maxKeyBytes());
        assertEquals(494, summary.maxValueBytes());
        var wrongPrefix = policy(rows, fill(13));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.pageSignedBody(
                pending(), wrongPrefix, wrongPrefix.initialAuthority(), 0, rows));
        var split = new SourceBootstrapCodec.SourcePolicy(64, 4 * 1024 * 1024, 128, 64, 262144,
                new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", 15),
                new SourceBootstrapCodec.CatalogConfigPolicy(1, fill(12), "private/catalog-config"),
                fill(13), fill(14), fill(15), fill(16), policy(rows, fill(15), 2).initialAuthority());
        assertTrue(SourceBootstrapCodec.pageSignedBody(pending(), split, split.initialAuthority(),
                0, rows.subList(0, 8)).length > 0);
        assertTrue(SourceBootstrapCodec.pageSignedBody(pending(), split, split.initialAuthority(),
                1, List.of(rows.get(8))).length > 0);
    }

    @Test
    void singlePageMustIncludeEveryAuthorizedRowBeforeSigning() {
        var rows = roster(0);
        var authority = policy(rows, fill(15));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.pageSignedBody(
                pending(), authority, authority.initialAuthority(), 0, rows.subList(0, rows.size() - 1)));
    }

    @Test
    void splitPageMustLeaveRowsForEveryOtherPageBeforeSigning() {
        var rows = roster(0);
        var authority = policy(rows, fill(15), 2);
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.pageSignedBody(
                pending(), authority, authority.initialAuthority(), 1, rows));
    }

    @Test
    void bootstrapRejectsMismatchedPhysicalKeysTagsAndUnpairedCurrentCatalog() throws IOException {
        var rows = LiveManagedIcebergCatalog.rows();
        for (Row row : rows.subList(3, rows.size())) {
            byte[] wrongKey = row.relativeKey();
            wrongKey[wrongKey.length - 1] ^= 1;
            reject(new Row(wrongKey, row.value(), row.cellTag(), row.currentCatalog()));
            reject(new Row(row.relativeKey(), row.value(), row.cellTag() == 1 ? 6 : 1, row.currentCatalog()));
            reject(new Row(row.relativeKey(), row.value(), row.cellTag(), !row.currentCatalog()));
        }
        Row current = rows.get(7);
        Row revision = rows.get(8);
        reject(current);
        reject(new Row(current.relativeKey(), revision.value(), 6, false));
        reject(new Row(revision.relativeKey(), current.value(), 6, true), revision);
    }

    @Test
    void bootstrapRejectsEvenChecksummedHistoryDriftAndUntrustedCatalogFeatures()
            throws IOException, GeneralSecurityException {
        var rows = LiveManagedIcebergCatalog.rows();
        Row current = rows.get(7);
        Row revision = rows.get(8);
        reject(current, changed(revision, revision.value().length - 33, 1));
        reject(changed(revision, 10, 8)); // remove the managed format feature bit
        reject(changed(revision, 19, 3)); // delivery envelope revision must equal one
        reject(changed(revision, 24, 6)); // config transfer instead of immutable revision
        byte[] corrupted = revision.value();
        corrupted[corrupted.length - 1] ^= 1;
        reject(new Row(revision.relativeKey(), corrupted, 6, false));
    }

    @Test
    void acceptedHistoryRejectsChecksummedIdentityDriftAndForeignOwners() throws Exception {
        var history = LiveLanceTaskRegistration.history();
        for (Row row : history) {
            if (row.cellTag() != 2 && row.cellTag() != 5) continue;
            var corrupted = new java.util.ArrayList<>(history);
            corrupted.set(corrupted.indexOf(row), changed(row, row.value().length - 33, 1));
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(corrupted));
        }
        var missingActor = history.stream().filter(row -> row.cellTag() != 1 || row.value()[24] != 2).toList();
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(missingActor));
    }

    private static void reject(Row... rows) {
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(List.of(rows)));
    }

    private static Row changed(Row row, int offset, int mask) throws GeneralSecurityException {
        byte[] raw = row.value();
        raw[offset] ^= mask;
        var digest = MessageDigest.getInstance("SHA-256");
        digest.update(bytes("PANGROVA-META-STORAGE-V1\0"));
        digest.update(raw, 0, raw.length - 32);
        System.arraycopy(digest.digest(), 0, raw, raw.length - 32, 32);
        return new Row(row.relativeKey(), raw, row.cellTag(), row.currentCatalog());
    }

    @Test
    void signerAndRecoveryCommitmentsOwnAllDigestBytes() {
        var route = new MetaRoute(bytes("cluster"), bytes("root"),
                SourceBootstrapCodec.SOURCE_SCOPE.toByteArray(), 1, 9, 1);
        byte[] input = fill(17);
        var pending = new SourceBootstrapCodec.Pending(route,
                new SourceBootstrapCodec.LogId(1, 0, 9), new SourceBootstrapCodec.LogId(1, 0, 1), input);
        var manifest = new SourceBootstrapCodec.ManifestRef(1, input, "private/source.pb", "v1", 1, input);
        var authority = new SourceBootstrapCodec.InitialAuthority(
                manifest, input, input, 3, 455, 1, 87, 96, 16, 65536, 1);
        var frame = new SourceBootstrapCodec.FramePolicy(1, input, "private/frame", 15);
        var config = new SourceBootstrapCodec.CatalogConfigPolicy(1, input, "private/config");
        var policy = new SourceBootstrapCodec.SourcePolicy(64, 1048576, 128, 64, 262144, frame, config,
                input, input, input, input, authority);
        byte[] expectedPolicy = policy.commitment();
        byte[] expectedPending = pending.encode();

        input[0] = 0;
        for (byte[] digest : List.of(pending.groupDescriptorSha256(), manifest.scopeSha256(),
                manifest.contentSha256(), authority.semanticRosterSha256(), authority.originAuthoritySha256(),
                frame.scopeSha256(), config.scopeSha256(), policy.nativeReleaseSignerSha256(),
                policy.frameProviderSignerSha256(), policy.bootstrapAuthoritySignerSha256(),
                policy.catalogConfigSignerSha256())) {
            assertArrayEquals(fill(17), digest);
            digest[0] = 0;
        }
        assertArrayEquals(expectedPolicy, policy.commitment());
        assertArrayEquals(expectedPending, pending.encode());
        for (byte[] invalid : List.of(new byte[31], new byte[32], new byte[33])) {
            assertThrows(IllegalArgumentException.class,
                    () -> new SourceBootstrapCodec.FramePolicy(1, invalid, "private/frame", 15));
        }
    }

    @Test
    void membershipMatchesRustPrincipalIndexAndCannotMoveBetweenTenants() throws java.io.IOException {
        var original = LiveManagedIcebergCatalog.emptyCatalogRows().get(3);
        var member = SourceBootstrapCodec.aclMember("tenant-a", "lake-owner");
        assertArrayEquals(original.relativeKey(), member.relativeKey());
        assertArrayEquals(original.value(), member.value());
        var moved = SourceBootstrapCodec.aclMember("tenant-b", "lake-owner");
        var peer = SourceBootstrapCodec.aclMember("tenant-a", "bob");
        assertEquals(3, SourceBootstrapCodec.rosterSummary(List.of(member, moved, peer)).records());
        for (var other : List.of(moved, peer)) {
            var forged = new SourceBootstrapCodec.Row(other.relativeKey(), member.value(), 1, false);
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(List.of(forged)));
        }
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclMember("tenant-a", ""));
    }

    @Test
    void signedTenantLimitIsRequiredAndBoundedEvenForChecksummedRows() throws GeneralSecurityException {
        var zero = SourceBootstrapCodec.aclTenant("tenant-a", true, List.of(), List.of(),
                        new TenantQueryLimits(0, 0, 0, 0));
        var maximum = SourceBootstrapCodec.aclTenant("tenant-a", true, List.of(), List.of(),
                        new TenantQueryLimits(Integer.MAX_VALUE, Integer.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE));
        assertArrayEquals(zero.relativeKey(), maximum.relativeKey());
        var first = SourceBootstrapCodec.rosterSummary(List.of(zero));
        var last = SourceBootstrapCodec.rosterSummary(List.of(maximum));
        assertFalse(Arrays.equals(first.hash(), last.hash()));
        assertThrows(IllegalArgumentException.class,
                () -> SourceBootstrapCodec.aclTenant("tenant-a", true, List.of(), List.of(),
                        new TenantQueryLimits(-1, 0, 0, 0)));
        int start = zero.value().length - 32 - 24;
        for (int offset : List.of(0, 4, 8, 16)) {
            reject(changed(zero, start + offset, 0x80));
        }
        assertThrows(IllegalArgumentException.class, () -> new TenantQueryLimits(1, -1, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new TenantQueryLimits(1, 1, -1, 0));
        assertThrows(IllegalArgumentException.class, () -> new TenantQueryLimits(1, 1, 1, -1));
        byte[] onlyConcurrent = HexFormat.of().parseHex(
                "00270000000000000000010000000000000000010000001401000874656e616e742d61010000000000000020752e9de1d0932b0ca4b0d4b755f4d087f73bc2afe7883454664923ba3cf4b878");
        reject(new Row(zero.relativeKey(), onlyConcurrent, zero.cellTag(), false));
        byte[] missingLimit = HexFormat.of().parseHex(
                "00270000000000000000010000000000000000010000001001000874656e616e742d6101000000006c70503c3c0cf9fcfeb7fd08d041117650a7d32c91de3f841be4e9ae56f6e573");
        reject(new Row(zero.relativeKey(), missingLimit, zero.cellTag(), false));
    }

    @Test
    void tenantNameListsUseStrictUtf8OrderBeforeTheLimit() {
        var allowed = List.of("\ue000", "\ud800\udc00");
        var row = SourceBootstrapCodec.aclTenant("tenant-a", true, allowed, List.of("raw"),
                        new TenantQueryLimits(1, 0, 0, 0));
        assertEquals(1, SourceBootstrapCodec.rosterSummary(List.of(row)).records());
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclTenant(
                "tenant-a", true, List.of("lake", "lake"), List.of(),
                        new TenantQueryLimits(0, 0, 0, 0)));
    }

    @Test
    void tenantQueryLimitsConsumeTwentyFourBytesOfTheAclPayloadBudget() {
        int maximumPayload = 1024 * 1024;
        int envelope = 56;
        var empty = SourceBootstrapCodec.aclTenant("tenant-a", true, List.of(), List.of(),
                        new TenantQueryLimits(0, 0, 0, 0));
        int room = maximumPayload - (empty.value().length - envelope);
        var full = SourceBootstrapCodec.aclTenant("tenant-a", true, catalogs(room), List.of(),
                        new TenantQueryLimits(1, 0, 0, 0));
        assertEquals(maximumPayload + envelope, SourceBootstrapCodec.rosterSummary(List.of(full)).maxValueBytes());
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclTenant(
                "tenant-a", true, catalogs(room + 1), List.of(),
                        new TenantQueryLimits(1, 0, 0, 0)));
    }

    @Test
    void emptyTenantSubsetRemainsCommittedByTheOriginalRoster() {
        var summary = SourceBootstrapCodec.rosterSummary(List.of(SourceBootstrapCodec.aclAuthorizationRevision(1)));
        assertEquals("1565ebf55e5681066060a203977d05b26b23df139cce569140ee3ab7c826396e", hex(summary.hash()));
    }

    @Test
    void canonicalSourceBootstrapArtifactsMatchRustGolden() {
        var cluster = bytes("java-rust-interop-v17");
        var group = bytes("root");
        var tree = new MetaRoute(cluster, group,
                SourceBootstrapCodec.SOURCE_SCOPE.toByteArray(), 1, 9, 1);
        var pending = new SourceBootstrapCodec.Pending(tree,
                new SourceBootstrapCodec.LogId(1, 0, 9), new SourceBootstrapCodec.LogId(1, 0, 1), fill(10));
        List<SourceBootstrapCodec.Row> rows = List.of(
                SourceBootstrapCodec.aclAuthorizationRevision(1),
                SourceBootstrapCodec.aclTenant("tenant-a", true, List.of(), List.of(),
                        new TenantQueryLimits(32, 64, 10_000, 1L << 40)),
                SourceBootstrapCodec.sessionTenantRoster("tenant-a"));
        var summary = SourceBootstrapCodec.rosterSummary(rows);
        assertEquals("04b2f5bead25e7dce84ebff9e9570d092a03ab67bee47f020f77190df5d1c6bd", hex(summary.hash()));
        assertEquals(3, summary.records());
        assertEquals(455, summary.bytes());
        assertEquals(87, summary.maxKeyBytes());
        assertEquals(96, summary.maxValueBytes());
        var sortedKeys = new String[]{
                "0100000000000000011e01002573797374656d2f73656375726974792d736f757263652d7075626c69636174696f6e2f7631000106",
                "0100000000000000011e01002573797374656d2f73656375726974792d736f757263652d7075626c69636174696f6e2f7631000b01000874656e616e742d61",
                "0100000000000000012401002573797374656d2f73656375726974792d736f757263652d7075626c69636174696f6e2f7631000104002084bbc17b03085be7e4c04321563a9ebf38430770cde2ad802d402fce766722d7"};
        var sortedRaw = new String[]{
                "002700000000000000000100000000000000000100000009060000000000000001f4192ffb4842b5f9d24e0c82c0bbc2602cfcb91211921bf70694a0200f74ed3f",
                "00270000000000000000010000000000000000010000002801000874656e616e742d610100000000000000200000004000000000000027100000010000000000c06d6dae2a64a1fbe47468e59ab3be25792e268464eac556180d4e9cea573d90",
                "002e000000000000000001000000000000000001000000230484bbc17b03085be7e4c04321563a9ebf38430770cde2ad802d402fce766722d70000811c0fd7a366e5fd18bab542d88c9ac190e15d199f0c885a3d8cf6e0ea275a39"};
        for (int i = 0; i < 3; i++) {
            assertEquals(sortedKeys[i], "010000000000000001" + hex(summary.rows().get(i).relativeKey()));
            assertEquals(sortedRaw[i], hex(summary.rows().get(i).value()));
        }
        var authority = new SourceBootstrapCodec.InitialAuthority(
                new SourceBootstrapCodec.ManifestRef(1, fill(17), "private/import/fixture/source.pb",
                        "fixture-v1", 1, summary.hash()),
                summary.hash(), fill(18), 3, 455, 1, 87, 96, 16, 65536, 1);
        var policy = new SourceBootstrapCodec.SourcePolicy(64, 1048576, 128, 64, 262144,
                new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/source-frame", 15),
                new SourceBootstrapCodec.CatalogConfigPolicy(1, fill(12), "private/catalog-config"),
                fill(13), fill(14), fill(15), fill(16), authority);
        assertEquals("b76a0d616be98cdfd560133c98d494db18d7f76e366145e2efc834b0ca7590f6", hex(policy.commitment()));
        assertEquals("f21213d03d0653b80c934945cbfed1e337ec8ff22f6e9aed887fedb4ba6229c6",
                hex(policy.catalogConfig().commitment()));
        assertEquals("0035000000000000000000400000000000000009000000ac00156a6176612d727573742d696e7465726f702d7631370004726f6f74002573797374656d2f73656375726974792d736f757263652d7075626c69636174696f6e2f76310000000000000001000000000000000900000000000000010000000000000001000000000000000000000000000000090000000000000001000000000000000000000000000000010a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a3cd771894fc8bb054173a10a255a0a82be078c433513d8a45fa19ed4c556fc31",
                hex(pending.encode()));
        byte[] pageBody = SourceBootstrapCodec.pageSignedBody(pending, policy, authority, 0, rows);
        var independent = new SourceBootstrapCodec.InitialAuthority(
                new SourceBootstrapCodec.ManifestRef(1, fill(17), "private/import/fixture/source.pb",
                        "fixture-v1", 1, summary.hash()),
                summary.hash(), fill(18), 3, 455, 1, 87, 96, 16, 65536, 1);
        assertArrayEquals(pageBody, SourceBootstrapCodec.pageSignedBody(pending, policy, independent, 0, rows));
        assertArrayEquals(SourceBootstrapCodec.evidenceSignedBody(pending, pending.created(), policy, authority),
                SourceBootstrapCodec.evidenceSignedBody(pending, pending.created(), policy, independent));
        var changedOrigin = new SourceBootstrapCodec.InitialAuthority(
                authority.manifest(), summary.hash(), fill(19), 3, 455, 1, 87, 96, 16, 65536, 1);
        assertThrows(IllegalArgumentException.class,
                () -> SourceBootstrapCodec.pageSignedBody(pending, policy, changedOrigin, 0, rows));
        assertThrows(IllegalArgumentException.class,
                () -> SourceBootstrapCodec.evidenceSignedBody(pending, pending.created(), policy, changedOrigin));
        assertEquals("50414e47524f56412d4d4554412d4f524947494e414c2d534f555243452d424f4f5453545241502d504147452d56313700",
                hex(java.util.Arrays.copyOf(pageBody, 49)));
        assertEquals("3ef050a7842205887beb5e5f901433170cbd12a429eb9f765e7bba6cc0c83d82",
                hex(SourceBootstrapCodec.pageOperationId(pending, policy, 0)));
        byte[] pageSignature = new byte[64];
        Arrays.fill(pageSignature, (byte) 0x42);
        byte[] page = SourceBootstrapCodec.encodePage(pending, policy, authority, 0, rows, fill(0x21), pageSignature);
        assertEquals(0x00, page[0]);
        assertEquals(0xe4, page[1] & 0xff);
        var evidence = SourceBootstrapCodec.encodeEvidence(pending,
                new SourceBootstrapCodec.LogId(1, 0, 9), policy, authority, fill(0x21), pageSignature);
        assertEquals("6406f4358461c0bcc4347d4d128a69d21f318bdb164fe76407369992b337d9e5",
                hex(SourceBootstrapCodec.evidenceOperationId(pending, policy)));
        assertEquals(0x00, evidence[0]);
        assertEquals(0xe4, evidence[1] & 0xff);
        var acceptance = SourceBootstrapCodec.catalogConfigAcceptanceBody(policy);
        assertEquals("002770616e67726f76612d696e646570656e64656e742d726f6c652d616363657074616e63652d7631001c4d4554415f434154414c4f475f434f4e4649475f50524f5649444552002865656565656565656565656565656565656565656565656565656565656565656565656565656565000766697874757265000c6f73782d61617263685f363400023439000131004030313031303130313031303130313031303130313031303130313031303130313031303130313031303130313031303130313031303130313031303130313031004030323032303230323032303230323032303230323032303230323032303230323032303230323032303230323032303230323032303230323032303230323032004030333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033303330333033004030343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034303430343034000c666978747572652d726f6c650040303930393039303930393039303930393039303930393039303930393039303930393039303930393039303930393039303930393039303930393039303930390000000100584d4554415f434154414c4f475f434f4e4649475f5631373a66323132313364303364303635336238306339333439343563626665643165333337656338666632326636653961656438383766656462346261363232396336", hex(acceptance));
        byte[] signature = new byte[64]; java.util.Arrays.fill(signature, (byte) 0x43);
        byte[] intent = SourceBootstrapCodec.catalogConfigIntentDigest(tree, bytes("catalog-config-qualification"),
                Instant.ofEpochSecond(5000), policy, fill(0xA1), 5, fill(0x31), acceptance, signature);
        assertEquals("87ed636c260796ffe413d04d24cbe270a130458468c695dd481362fb0b2cfb0b", hex(intent));
        assertEquals("d90a755f199f076b472c7729fbc84160875ae1ae608ba771d3dc2ba17ddb74cf",
                hex(SourceBootstrapCodec.bootstrapIntentDigest(fill(0xA1), 5,
                        Instant.ofEpochSecond(5000), tree, true, page)));
        assertEquals("6066d737f56eca6f0cca01ac0f019fe744e7d22c45e6129d1634152e41110187",
                hex(SourceBootstrapCodec.bootstrapIntentDigest(fill(0xA1), 5,
                        Instant.ofEpochSecond(5000), tree, false, evidence)));
    }

    @Test
    void rejectsUnsignedOrMalformedBootstrapInputs() {
        var pending = pending();
        var rows = roster(0);
        var policy = policy(rows, fill(15));
        var authority = policy.initialAuthority();
        var acceptance = SourceBootstrapCodec.catalogConfigAcceptanceBody(policy);
        byte[] signature = new byte[64];
        Arrays.fill(signature, (byte) 1);
        for (byte[] invalid : List.of(Arrays.copyOf(signature, 63), new byte[64], Arrays.copyOf(signature, 65))) {
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.encodePage(
                    pending, policy, authority, 0, rows, fill(1), invalid));
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.encodeEvidence(
                    pending, pending.created(), policy, authority, fill(1), invalid));
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.catalogConfigIntentDigest(
                    pending.route(), bytes("config"), Instant.EPOCH, policy, fill(1), 1, fill(2), acceptance, invalid));
        }
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.catalogConfigIntentDigest(
                pending.route(), bytes("config"), Instant.EPOCH, policy, fill(1), 1, fill(2), new byte[4097], signature));
        byte[] evidence = SourceBootstrapCodec.encodeEvidence(
                pending, pending.created(), policy, authority, fill(1), signature);
        byte[] zeroKey = evidence.clone();
        Arrays.fill(zeroKey, evidence.length - 96, evidence.length - 64, (byte) 0);
        Arrays.fill(evidence, evidence.length - 64, evidence.length, (byte) 0);
        byte[] oversized = new byte[8193];
        Arrays.fill(oversized, (byte) 1);
        for (byte[] invalid : List.of(zeroKey, evidence, oversized)) {
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.bootstrapIntentDigest(
                    fill(1), 1, Instant.EPOCH, pending.route(), false, invalid));
        }
    }

    @Test
    void pageSigningAndWireLimitsIncludeDifferentDomainLengths() throws GeneralSecurityException {
        int signingLimit = 1280 * 1024;
        int trailer = 32 + 64;
        int domain = bytes("PANGROVA-META-ORIGINAL-SOURCE-BOOTSTRAP-PAGE-V17\0").length;
        var pending = pending();
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        byte[] encoded = keys.getPublic().getEncoded();
        byte[] publicKey = Arrays.copyOfRange(encoded, encoded.length - 32, encoded.length);
        byte[] pin = MessageDigest.getInstance("SHA-256").digest(publicKey);
        var base = roster(0);
        var basePolicy = policy(base, pin);
        int overhead = SourceBootstrapCodec.pageSignedBody(
                pending, basePolicy, basePolicy.initialAuthority(), 0, base).length;
        int room = signingLimit - trailer - overhead;
        var exact = roster(room);
        var exactPolicy = policy(exact, pin);
        var body = SourceBootstrapCodec.pageSignedBody(pending, exactPolicy, exactPolicy.initialAuthority(), 0, exact);
        assertEquals(signingLimit, trailer + body.length);
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(body);
        byte[] page = SourceBootstrapCodec.encodePage(
                pending, exactPolicy, exactPolicy.initialAuthority(), 0, exact, publicKey, signer.sign());
        assertEquals(signingLimit - domain, page.length);
        assertArrayEquals(page, SourceBootstrapCodec.boundPage(pending, exactPolicy, 0, page).toByteArray());
        assertEquals(32, SourceBootstrapCodec.bootstrapIntentDigest(
                fill(1), 1, Instant.EPOCH, pending.route(), true, page).length);
        var excess = roster(room + 1);
        var excessPolicy = policy(excess, pin);
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.pageSignedBody(
                pending, excessPolicy, excessPolicy.initialAuthority(), 0, excess));
        byte[] oversized = Arrays.copyOf(page, page.length + 1);
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.bootstrapIntentDigest(
                fill(1), 1, Instant.EPOCH, pending.route(), true, oversized));
    }

    @Test
    void evidenceCoversTheEntireCreationLogIdentityBeforeSigningAndDispatch() throws GeneralSecurityException {
        var original = pending();
        var pending = new SourceBootstrapCodec.Pending(original.route(), new SourceBootstrapCodec.LogId(1, 2, 9),
                original.membership(), original.groupDescriptorSha256());
        byte[] key = fill(17);
        var policy = policy(roster(0), MessageDigest.getInstance("SHA-256").digest(key));
        var authority = policy.initialAuthority();
        byte[] signature = new byte[64];
        Arrays.fill(signature, (byte) 1);
        byte[] evidence = SourceBootstrapCodec.encodeEvidence(
                pending, pending.created(), policy, authority, key, signature);
        assertArrayEquals(evidence, SourceBootstrapCodec.boundEvidence(pending, policy, evidence).toByteArray());
        int offset = Short.BYTES + pending.encode().length;
        for (var changed : List.of(new SourceBootstrapCodec.LogId(1, 3, 9), new SourceBootstrapCodec.LogId(1, 1, 10),
                new SourceBootstrapCodec.LogId(2, 0, 9), new SourceBootstrapCodec.LogId(0, 0, 10),
                new SourceBootstrapCodec.LogId(2, 0, 8))) {
            assertThrows(IllegalArgumentException.class, () ->
                    SourceBootstrapCodec.evidenceSignedBody(pending, changed, policy, authority));
            byte[] foreign = evidence.clone();
            java.nio.ByteBuffer.wrap(foreign).position(offset)
                    .putLong(changed.term()).putLong(changed.node()).putLong(changed.index());
            assertThrows(IllegalArgumentException.class, () ->
                    SourceBootstrapCodec.boundEvidence(pending, policy, foreign));
        }
    }

    @Test
    void signedPageDoesNotAuthorizeAnotherValidOrdinalOrASeparateSigner() throws GeneralSecurityException {
        var pending = pending();
        var rows = roster(0);
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        byte[] encoded = keys.getPublic().getEncoded();
        byte[] key = Arrays.copyOfRange(encoded, encoded.length - 32, encoded.length);
        var policy = policy(rows, MessageDigest.getInstance("SHA-256").digest(key), 2);
        var first = rows.subList(0, 2);
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(SourceBootstrapCodec.pageSignedBody(pending, policy, policy.initialAuthority(), 0, first));
        byte[] page = SourceBootstrapCodec.encodePage(
                pending, policy, policy.initialAuthority(), 0, first, key, signer.sign());
        var bound = SourceBootstrapCodec.boundPage(pending, policy, 0, page);
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.boundPage(pending, policy, 1, page));
        page[page.length - 64 - key.length] ^= 1;
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.boundPage(pending, policy, 0, page));
        signer.initVerify(keys.getPublic());
        signer.update(SourceBootstrapCodec.pageSignedBody(pending, policy, policy.initialAuthority(), 0, first));
        assertEquals(key[0], bound.byteAt(bound.size() - 64 - key.length));
        assertTrue(signer.verify(bound.substring(bound.size() - 64).toByteArray()));
    }

    private static SourceBootstrapCodec.Pending pending() {
        var route = new MetaRoute(bytes("cluster"), bytes("root"),
                SourceBootstrapCodec.SOURCE_SCOPE.toByteArray(), 1, 9, 1);
        return new SourceBootstrapCodec.Pending(route, new SourceBootstrapCodec.LogId(1, 0, 9),
                new SourceBootstrapCodec.LogId(1, 0, 1), fill(10));
    }

    private static SourceBootstrapCodec.SourcePolicy policy(List<SourceBootstrapCodec.Row> rows, byte[] pin) {
        return policy(rows, pin, 1);
    }

    private static SourceBootstrapCodec.SourcePolicy policy(List<SourceBootstrapCodec.Row> rows, byte[] pin, int pages) {
        var summary = SourceBootstrapCodec.rosterSummary(rows);
        var authority = new SourceBootstrapCodec.InitialAuthority(
                new SourceBootstrapCodec.ManifestRef(1, fill(17), "private/source.pb", "v1", 1, summary.hash()),
                summary.hash(), fill(18), summary.records(), summary.bytes(), 1, summary.maxKeyBytes(),
                summary.maxValueBytes(), 16, 65536, pages);
        return new SourceBootstrapCodec.SourcePolicy(64, 4 * 1024 * 1024, 128, 64, 262144,
                new SourceBootstrapCodec.FramePolicy(1, fill(11), "private/frame", 15),
                new SourceBootstrapCodec.CatalogConfigPolicy(1, fill(12), "private/config"),
                fill(13), fill(14), pin, fill(16), authority);
    }

    private static List<SourceBootstrapCodec.Row> roster(int catalogBytes) {
        return List.of(SourceBootstrapCodec.aclAuthorizationRevision(1),
                SourceBootstrapCodec.aclTenant("tenant-a", true, catalogs(catalogBytes / 2), List.of(),
                        new TenantQueryLimits(32, 64, 10_000, 1L << 40)),
                SourceBootstrapCodec.aclTenant("tenant-b", true, catalogs(catalogBytes - catalogBytes / 2), List.of(),
                        new TenantQueryLimits(32, 64, 10_000, 1L << 40)),
                SourceBootstrapCodec.sessionTenantRoster("tenant-a"),
                SourceBootstrapCodec.sessionTenantRoster("tenant-b"));
    }

    private static List<String> catalogs(int framedBytes) {
        if (framedBytes == 0) return List.of();
        // Each sorted catalog has a two-byte frame and a four-digit unique prefix.
        int count = 1024;
        int padding = framedBytes / count - Short.BYTES - 4;
        return IntStream.range(0, count)
                .mapToObj(i -> (1000 + i) + "x".repeat(padding + (i < framedBytes % count ? 1 : 0)))
                .toList();
    }
}
