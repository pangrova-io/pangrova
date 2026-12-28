package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadColumn;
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
                new ReadSubject("alex", 3, roles), new ReadSnapshot(2, URI, 19, reference("v2", metadata)),
                Optional.of("id>3"), columns);
    }

    @Test
    void matchesRustPhysicalKeyAndSignedOriginalWithFilterDenyAndMask() throws NoSuchAlgorithmException {
        byte[] metadata = metadata();
        Row original = policy(ROLES, metadata, List.of(ID, NAME));
        metadata[0] = 0;
        MessageDigest hash = MessageDigest.getInstance("SHA-256");
        assertEquals("14d14f617e01fcdf7a0d28730cde5ba22027d96ad180124d63579330bac2f700",
                HexFormat.of().formatHex(hash.digest(original.relativeKey())));
        assertEquals("706ca22592705bd62240c65ffa6366db07f4e09614d6bb78c392e486431ad743",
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
                new ReadSnapshot(2, URI, 19, reference("v2", metadata())), Optional.empty(), List.of(ID)));
    }

    @Test
    void rejectsMisroutedRevisionsAndSignsTheExactVersionEvenWhenContentIsIdentical() {
        var ref = reference("v2", metadata());
        assertThrows(IllegalArgumentException.class, () -> new ReadSnapshot(0, URI, 19, ref));
        assertThrows(IllegalArgumentException.class, () -> new ReadSnapshot(2, URI, 0, ref));
        for (String uri : List.of(URI + "?version=v2", URI.replace("events", "other"),
                URI.replace("s3://", "oss://"), URI.replace("s3://", "s3a://"))) {
            assertThrows(IllegalArgumentException.class, () -> new ReadSnapshot(2, uri, 19, ref));
        }
        var current = policy(ROLES, metadata(), List.of(ID));
        var prior = SourceBootstrapCodec.aclIcebergRead("tenant", "lake", "raw", "events", "d1", TABLE_ID,
                new ReadSubject("alex", 3, ROLES), new ReadSnapshot(2, URI, 19, reference("v1", metadata())),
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
