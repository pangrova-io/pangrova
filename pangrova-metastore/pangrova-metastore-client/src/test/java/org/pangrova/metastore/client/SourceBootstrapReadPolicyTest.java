package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.meta.v1.ManagedPaimonReadColumn;
import org.pangrova.protocol.meta.v1.ManagedPaimonReadPolicy;
import org.pangrova.protocol.meta.v1.ManagedPaimonSchemaObservation;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadColumn;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMember;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMemberKind;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadSnapshot;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadSubject;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class SourceBootstrapReadPolicyTest {
    private static final UUID TABLE_ID = UUID.fromString("07070707-0707-0707-0707-070707070707");
    private static final String KEY = "warehouse/events/metadata/v2.metadata.json";
    private static final String URI = "s3://bucket/" + KEY;
    private static final List<String> ROLES = List.of("ddl", "reader");
    private static final ReadColumn ID = new ReadColumn(1, "id", false, Optional.empty());
    private static final ReadColumn NAME = new ReadColumn(4, "name", true, Optional.of("hide(name)"));

    @Test
    void signsPaimonFirstOccupantAndRejectsAmbiguousSubjects() throws NoSuchAlgorithmException {
        var subject = new ReadSubject("alex", 3, ROLES);
        var row = SourceBootstrapCodec.aclPaimonRead("tenant", "lake", "raw", "events", "d1", 4,
                "09".repeat(32), subject);
        assertEquals("3e2464e64aed0ad7b422fa6e47d4043bdebf1ca68144a6dc59037dec933d004f",
                HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(row.value())));
        assertEquals(1, SourceBootstrapCodec.rosterSummary(List.of(row)).records());
        var other = SourceBootstrapCodec.aclPaimonRead("tenant", "lake", "raw", "events", "d1", 4,
                "09".repeat(32), new ReadSubject("bob", 3, ROLES));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(List.of(row, other)));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclPaimonRead(
                "tenant", "lake", "raw", "events", "d1", 4, "00".repeat(32), subject));
    }

    @Test
    void signsRestrictedPaimonPolicyBoundToSubjectAndRejectsMalformedRosters() throws NoSuchAlgorithmException {
        var subject = new ReadSubject("alex", 3, ROLES);
        var columns = List.of(
                new SourceBootstrapCodec.PaimonReadColumn(0, "id", true, Optional.empty()),
                new SourceBootstrapCodec.PaimonReadColumn(1, "name", true, Optional.of("hide(name)")));
        var row = SourceBootstrapCodec.aclPaimonRestrictedRead("tenant", "lake", "raw", "events", "d1", 4,
                "09".repeat(32), subject, Optional.of("id>3"), columns);
        assertEquals("0f0bc0d66ffce09a45e803216a99978c9978772f952526922211cd9968a2279a",
                HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(row.value())));
        assertEquals(1, SourceBootstrapCodec.rosterSummary(List.of(row)).records());
        var old = SourceBootstrapCodec.aclPaimonRead("tenant", "lake", "raw", "events", "d1", 4,
                "09".repeat(32), subject);
        org.junit.jupiter.api.Assertions.assertFalse(Arrays.equals(old.relativeKey(), row.relativeKey()));
        var otherPrincipal = SourceBootstrapCodec.aclPaimonRestrictedRead("tenant", "lake", "raw", "events", "d1", 4,
                "09".repeat(32), new ReadSubject("bob", 3, ROLES), Optional.of("id>3"), columns);
        assertEquals(2, SourceBootstrapCodec.rosterSummary(List.of(row, otherPrincipal)).records());
        var changed = SourceBootstrapCodec.aclPaimonRestrictedRead("tenant", "lake", "raw", "events", "d1", 4,
                "09".repeat(32), subject, Optional.of("id<3"), columns);
        assertThrows(IllegalArgumentException.class,
                () -> SourceBootstrapCodec.rosterSummary(List.of(row, changed)));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclPaimonRestrictedRead(
                "tenant", "lake", "raw", "events", "d1", 0, "09".repeat(32), subject, Optional.empty(), columns));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclPaimonRestrictedRead(
                "tenant", "lake", "raw", "events", "d1", 4, "00".repeat(32), subject, Optional.empty(), columns));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclPaimonRestrictedRead(
                "tenant", "lake", "raw", "events", "d1", 4, "09".repeat(32), subject, Optional.empty(), List.of()));
        assertThrows(IllegalArgumentException.class,
                () -> new SourceBootstrapCodec.PaimonReadColumn(-1, "id", true, Optional.empty()));
        assertThrows(IllegalArgumentException.class,
                () -> new SourceBootstrapCodec.PaimonReadColumn(0, "*", true, Optional.empty()));
        assertThrows(IllegalArgumentException.class,
                () -> new SourceBootstrapCodec.PaimonReadColumn(0, "id", true, Optional.of(" ")));
        assertThrows(IllegalArgumentException.class,
                () -> new SourceBootstrapCodec.PaimonReadColumn(0, "id", false, Optional.of("hide(id)")));
        for (var bad : List.of(
                List.of(new SourceBootstrapCodec.PaimonReadColumn(1, "id", true, Optional.empty()),
                        new SourceBootstrapCodec.PaimonReadColumn(0, "name", true, Optional.empty())),
                List.of(new SourceBootstrapCodec.PaimonReadColumn(0, "id", true, Optional.empty()),
                        new SourceBootstrapCodec.PaimonReadColumn(1, "ID", true, Optional.empty())))) {
            assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclPaimonRestrictedRead(
                    "tenant", "lake", "raw", "events", "d1", 4, "09".repeat(32), subject, Optional.empty(), bad));
        }
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclPaimonRestrictedRead(
                "tenant", "lake", "raw", "events", "d1", 4, "09".repeat(32), subject, Optional.of(" "), columns));
    }

    @Test
    void decodesRestrictedPaimonObservationPolicyAndRefusesMalformedOrForeignShapes() {
        var valid = ManagedPaimonSchemaObservation.newBuilder().setRawRead(true)
                .setReadPolicy(ManagedPaimonReadPolicy.newBuilder().setRowFilter("id > 0")
                        .addColumns(ManagedPaimonReadColumn.newBuilder().setFieldId(0).setName("id")
                                .setReadable(true))
                        .addColumns(ManagedPaimonReadColumn.newBuilder().setFieldId(1).setName("email")
                                .setReadable(true).setMask("NULL")))
                .build();
        var policy = PaimonCatalogClient.readPolicy(valid, PaimonCatalogClient.SchemaPurpose.READ).orElseThrow();
        assertEquals(Optional.of("id > 0"), policy.rowFilter());
        assertEquals(2, policy.columns().size());
        assertEquals(0, policy.columns().get(0).fieldId());
        assertEquals(Optional.of("NULL"), policy.columns().get(1).mask());
        assertEquals(Optional.empty(),
                PaimonCatalogClient.readPolicy(valid.toBuilder().clearReadPolicy().build(),
                        PaimonCatalogClient.SchemaPurpose.READ));
        assertThrows(RuntimeException.class, () -> PaimonCatalogClient.readPolicy(
                valid, PaimonCatalogClient.SchemaPurpose.DESCRIBE));
        assertThrows(RuntimeException.class, () -> PaimonCatalogClient.readPolicy(
                valid.toBuilder().setRawRead(false).build(), PaimonCatalogClient.SchemaPurpose.READ));
        var noColumns = valid.toBuilder().setReadPolicy(
                ManagedPaimonReadPolicy.newBuilder().setRowFilter("id > 0")).build();
        assertThrows(RuntimeException.class, () -> PaimonCatalogClient.readPolicy(
                noColumns, PaimonCatalogClient.SchemaPurpose.READ));
        var blankMask = valid.toBuilder().setReadPolicy(ManagedPaimonReadPolicy.newBuilder()
                .addColumns(ManagedPaimonReadColumn.newBuilder().setFieldId(0).setName("id")
                        .setReadable(true).setMask(" "))).build();
        assertThrows(RuntimeException.class, () -> PaimonCatalogClient.readPolicy(
                blankMask, PaimonCatalogClient.SchemaPurpose.READ));
        var unreadableMask = valid.toBuilder().setReadPolicy(ManagedPaimonReadPolicy.newBuilder()
                .addColumns(ManagedPaimonReadColumn.newBuilder().setFieldId(0).setName("id")
                        .setReadable(false).setMask("NULL"))).build();
        assertThrows(RuntimeException.class, () -> PaimonCatalogClient.readPolicy(
                unreadableMask, PaimonCatalogClient.SchemaPurpose.READ));
        var unordered = valid.toBuilder().setReadPolicy(ManagedPaimonReadPolicy.newBuilder()
                .addColumns(ManagedPaimonReadColumn.newBuilder().setFieldId(1).setName("id").setReadable(true))
                .addColumns(ManagedPaimonReadColumn.newBuilder().setFieldId(0).setName("email").setReadable(true)))
                .build();
        assertThrows(RuntimeException.class, () -> PaimonCatalogClient.readPolicy(
                unordered, PaimonCatalogClient.SchemaPurpose.READ));
        var hugeId = valid.toBuilder().setReadPolicy(ManagedPaimonReadPolicy.newBuilder()
                .addColumns(ManagedPaimonReadColumn.newBuilder().setFieldId(-1).setName("id").setReadable(true)))
                .build();
        assertThrows(RuntimeException.class, () -> PaimonCatalogClient.readPolicy(
                hugeId, PaimonCatalogClient.SchemaPurpose.READ));
    }

    private static byte[] metadata() {
        byte[] hash = new byte[32];
        Arrays.fill(hash, (byte) 9);
        return hash;
    }

    private static TransferObject reference(String version, byte[] metadata) {
        var revision = new ExactObjectRevision(StorageType.S3, "08".repeat(32), KEY, version, 512);
        return new TransferObject(revision, HexFormat.of().formatHex(metadata));
    }

    private static Row policy(List<String> roles, byte[] metadata, List<ReadColumn> columns) {
        return SourceBootstrapCodec.aclIcebergRead("tenant", "lake", "raw", "events", "d1", TABLE_ID,
                new ReadSubject("alex", 3, roles), new ReadSnapshot(2, URI, 19, reference("v2", metadata), List.of()),
                Optional.of("id>3"), columns);
    }

    private static ReadMember member(ReadMemberKind role, String key) {
        int id = role.tag;
        var revision = new ExactObjectRevision(StorageType.S3, "08".repeat(32),
                "warehouse/events/" + key, "v" + id, 100 + id);
        byte[] hash = new byte[32];
        Arrays.fill(hash, (byte) id);
        return new ReadMember(role, new TransferObject(revision, HexFormat.of().formatHex(hash)));
    }

    @Test
    void canonicalMemberVersionsAndRolesMatchRustAndArePartOfTheSignedCell() throws NoSuchAlgorithmException {
        var members = List.of(member(ReadMemberKind.DATA, "data/a.parquet"),
                member(ReadMemberKind.DELETE, "data/b.delete.parquet"),
                member(ReadMemberKind.MANIFEST_LIST, "metadata/list.avro"),
                member(ReadMemberKind.MANIFEST, "metadata/part.avro"));
        var metadata = reference("v2", metadata());
        var snapshot = new ReadSnapshot(2, URI, 19, metadata, members);
        Row original = SourceBootstrapCodec.aclIcebergRead("tenant", "lake", "raw", "events", "d1", TABLE_ID,
                new ReadSubject("alex", 3, ROLES), snapshot, Optional.of("id>3"), List.of(ID, NAME));
        assertEquals("ecedfc760f4132b3e9e81c5ef7dfd27adb4edc9593778e19f9837b19925cd30f",
                HexFormat.of().formatHex(IcebergReadRoster.digest(TABLE_ID, snapshot).toByteArray()));
        assertEquals("552dc75aacd04a55f7afaec93065fc5ca84b82ed3037450cc9bc936aebe31bdc",
                HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(original.value())));
        assertEquals(1, SourceBootstrapCodec.rosterSummary(List.of(original)).records());
        var empty = new ReadSnapshot(2, URI, 19, metadata, List.of());
        assertThrows(IllegalArgumentException.class, () -> IcebergReadRoster.digest(TABLE_ID, empty));
    }

    @Test
    void rejectsOutOfScopeIncompleteOrAmbiguousRosters() {
        var metadata = reference("v2", metadata());
        var list = member(ReadMemberKind.MANIFEST_LIST, "metadata/list.avro");
        var manifest = member(ReadMemberKind.MANIFEST, "metadata/part.avro");
        var duplicate = member(ReadMemberKind.MANIFEST_LIST, "metadata/list-2.avro");
        var foreign = new ExactObjectRevision(StorageType.S3, "08".repeat(32), "warehouse/events2/a", "v3", 103);
        var other = new ReadMember(ReadMemberKind.DATA, new TransferObject(foreign, "09".repeat(32)));
        var changedScope = new ExactObjectRevision(StorageType.S3, "11".repeat(32),
                "warehouse/events/data/a", "v3", 103);
        var changed = new ReadMember(ReadMemberKind.DATA, new TransferObject(changedScope, "09".repeat(32)));
        for (var members : List.of(List.of(list), List.of(manifest), List.of(manifest, list),
                List.of(list, list, manifest), List.of(duplicate, list, manifest), List.of(list, manifest, other),
                List.of(changed, list, manifest), List.of(list, manifest, new ReadMember(ReadMemberKind.DATA, metadata)),
                Collections.nCopies(1025, list))) {
            assertThrows(IllegalArgumentException.class, () -> new ReadSnapshot(2, URI, 19, metadata, members));
        }
    }

    @Test
    void matchesRustPhysicalKeyAndSignedOriginalWithFilterDenyAndMask() throws NoSuchAlgorithmException {
        byte[] metadata = metadata();
        Row original = policy(ROLES, metadata, List.of(ID, NAME));
        metadata[0] = 0;
        MessageDigest hash = MessageDigest.getInstance("SHA-256");
        assertEquals("14d14f617e01fcdf7a0d28730cde5ba22027d96ad180124d63579330bac2f700",
                HexFormat.of().formatHex(hash.digest(original.relativeKey())));
        assertEquals("f8a1f09bac0ab58e9faf342f40d50e312266e3c639b503db20e488faef5c7207",
                HexFormat.of().formatHex(hash.digest(original.value())));
        assertEquals(1, SourceBootstrapCodec.rosterSummary(List.of(original)).records());
        Row conflict = policy(ROLES, metadata, List.of(ID));
        assertThrows(IllegalArgumentException.class,
                () -> SourceBootstrapCodec.rosterSummary(List.of(original, conflict)));
    }

    @Test
    void requiresExplicitOrderedRolesAndCompleteUnambiguousColumns() {
        for (List<String> roles : List.of(List.<String>of(), List.of("r", "r"), List.of("r", "b"), List.of("*"))) {
            assertThrows(IllegalArgumentException.class, () -> policy(roles, metadata(), List.of(ID)));
        }
        for (List<ReadColumn> columns : List.of(List.<ReadColumn>of(), List.of(ID, ID), List.of(NAME, ID),
                List.of(ID, new ReadColumn(2, "ID", true, Optional.empty())), Collections.nCopies(1025, ID))) {
            assertThrows(IllegalArgumentException.class, () -> policy(ROLES, metadata(), columns));
        }
        assertThrows(IllegalArgumentException.class, () -> policy(ROLES, new byte[32], List.of(ID)));
        assertThrows(IllegalArgumentException.class, () -> new ReadColumn(0, "id", true, Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> new ReadColumn(1, "*", true, Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> new ReadColumn(2, "name", true, Optional.of(" ")));
        assertThrows(IllegalArgumentException.class, () -> new ReadColumn(2, "name", false, Optional.of("hide(name)")));
        assertThrows(IllegalArgumentException.class, () -> new ReadColumn(2, "name\n", true, Optional.empty()));
        assertThrows(IllegalArgumentException.class,
                () -> new ReadColumn(2, "name", true, Optional.of("界".repeat(342))));
        assertThrows(IllegalArgumentException.class, () -> new ReadColumn(2, "\ud800", true, Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclIcebergRead("tenant", "lake",
                "raw", "*", "d1", TABLE_ID, new ReadSubject("alex", 3, ROLES),
                new ReadSnapshot(2, URI, 19, reference("v2", metadata()), List.of()),
                Optional.empty(), List.of(ID)));
    }

    @Test
    void rejectsMisroutedRevisionsAndSignsTheExactVersionEvenWhenContentIsIdentical() {
        var ref = reference("v2", metadata());
        assertThrows(IllegalArgumentException.class, () -> new ReadSnapshot(0, URI, 19, ref, List.of()));
        assertThrows(IllegalArgumentException.class, () -> new ReadSnapshot(2, URI, 0, ref, List.of()));
        for (String uri : List.of(URI + "?version=v2", URI.replace("events", "other"),
                URI.replace("s3://", "oss://"), URI.replace("s3://", "s3a://"))) {
            assertThrows(IllegalArgumentException.class, () -> new ReadSnapshot(2, uri, 19, ref, List.of()));
        }
        var current = policy(ROLES, metadata(), List.of(ID));
        var prior = SourceBootstrapCodec.aclIcebergRead("tenant", "lake", "raw", "events", "d1", TABLE_ID,
                new ReadSubject("alex", 3, ROLES), new ReadSnapshot(2, URI, 19, reference("v1", metadata()), List.of()),
                Optional.of("id>3"), List.of(ID));
        org.junit.jupiter.api.Assertions.assertArrayEquals(current.relativeKey(), prior.relativeKey());
        org.junit.jupiter.api.Assertions.assertFalse(Arrays.equals(current.value(), prior.value()));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(List.of(current, prior)));
    }

    @Test
    void rejectsChangedIdentityAndNonCanonicalFlagsEvenWithFreshChecksum() throws NoSuchAlgorithmException {
        Row original = policy(ROLES, metadata(), List.of(ID, NAME));
        byte[] key = original.relativeKey();
        key[key.length - 1] ^= 1;
        Row swapped = new Row(key, original.value(), 1, false);
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(List.of(swapped)));
        byte[] raw = original.value();
        int body = raw.length - 32;
        raw[body - "hide(name)".length() - 3] = 2;
        MessageDigest hash = MessageDigest.getInstance("SHA-256");
        hash.update("PANGROVA-META-STORAGE-V1\0".getBytes(StandardCharsets.US_ASCII));
        hash.update(raw, 0, body);
        System.arraycopy(hash.digest(), 0, raw, body, 32);
        Row invalid = new Row(original.relativeKey(), raw, 1, false);
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(List.of(invalid)));
    }
}
