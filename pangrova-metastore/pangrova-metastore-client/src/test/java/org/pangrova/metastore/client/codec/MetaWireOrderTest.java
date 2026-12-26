package org.pangrova.metastore.client.codec;

import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityObservation;
import org.pangrova.protocol.meta.v1.ReadRootSnapshotSlotResponse;
import org.pangrova.protocol.meta.v1.ResolveRootRecoveryOperationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationRequest;
import org.pangrova.protocol.meta.v1.RootSnapshotGrantChange;
import org.pangrova.protocol.meta.v1.RootSnapshotRoleChange;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotObservation;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotVersion;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetaWireOrderTest {
    @Test
    void observerWithProviderIdentityUsesTheRustOrder() throws IOException {
        var parser = MetaCoverageExtensionAuthorityObservation.parser();
        byte[] wire = HexFormat.of().parseHex("3a002a0170320169");
        var observer = MetaWireCodec.parseCanonical(wire, parser, wire.length);
        assertEquals("p", observer.getProviderLogicalId());
        assertEquals("i", observer.getProviderProcessIncarnation());
        assertEquals(MetaCoverageExtensionAuthorityObservation.SelectedCase.CURRENT_READ_ONLY_OBSERVER,
                observer.getSelectedCase());
        assertThrows(IllegalArgumentException.class, () ->
                MetaWireCodec.parseCanonical(observer.toByteArray(), parser, wire.length));
        assertThrows(IllegalArgumentException.class, () ->
                MetaWireCodec.parseCanonical(wire, parser, wire.length - 1));
        for (String suffix : new String[] {"3a00", "2200", "2a0170", "800600", "3a01"}) {
            byte[] malformed = HexFormat.of().parseHex("3a002a0170320169" + suffix);
            assertThrows(IllegalArgumentException.class, () ->
                    MetaWireCodec.parseCanonical(malformed, parser, malformed.length));
        }
    }

    @Test
    void allInterleavedBranchesRoundTripTheSameBytesAsProst() throws IOException {
        var stream = Objects.requireNonNull(getClass().getResourceAsStream("/meta-oneof.tsv"));
        try (var reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.US_ASCII))) {
            int count = 0;
            String line;
            while ((line = reader.readLine()) != null) {
                String[] fields = line.split("\\t");
                assertEquals(3, fields.length);
                check(parser(fields[0]), fields[1], HexFormat.of().parseHex(fields[2]));
                count++;
            }
            assertEquals(185, count);
        }
    }

    private static <T extends Message> void check(Parser<T> parser, String label, byte[] wire) throws IOException {
        T value = parser.parseFrom(wire);
        assertEquals(value, MetaWireCodec.parseCanonical(wire, parser, wire.length), label);
        assertArrayEquals(wire, MetaWireOrder.encode(value), label);
        byte[] generated = value.toByteArray();
        if (!Arrays.equals(wire, generated)) {
            assertThrows(IllegalArgumentException.class,
                    () -> MetaWireCodec.parseCanonical(generated, parser, generated.length), label);
        }
    }

    private static Parser<? extends Message> parser(String type) {
        return switch (type) {
            case "RootRecoveryMutationRequest" -> RootRecoveryMutationRequest.parser();
            case "ResolveRootRecoveryOperationRequest" -> ResolveRootRecoveryOperationRequest.parser();
            case "RootSnapshotRoleChange" -> RootSnapshotRoleChange.parser();
            case "RootSnapshotGrantChange" -> RootSnapshotGrantChange.parser();
            case "RootSnapshotSlotVersion" -> RootSnapshotSlotVersion.parser();
            case "RootSnapshotSlotObservation" -> RootSnapshotSlotObservation.parser();
            case "ReadRootSnapshotSlotResponse" -> ReadRootSnapshotSlotResponse.parser();
            case "MetaCoverageExtensionAuthorityObservation" -> MetaCoverageExtensionAuthorityObservation.parser();
            default -> throw new AssertionError(type);
        };
    }
}
