package org.pangrova.protocol.descriptor;

import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerStagePreparation;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class MetaGeneratedSerializationTest {
    @Test
    void registrationSerializesRepeatedLocalityThroughProtobufPayload() throws Exception {
        WorkerRegistration original = WorkerRegistration.newBuilder()
                .addDataLocality("zone-a")
                .addDataLocality("zone-β")
                .build();
        verifyRoundTrip(original, WorkerRegistration.class);
    }

    @Test
    void stageSerializesRepeatedMimeTypesThroughProtobufPayload() throws Exception {
        WorkerStagePreparation original = WorkerStagePreparation.newBuilder()
                .addAllowedMimeTypes("image/png")
                .addAllowedMimeTypes("application/octet-stream")
                .build();
        verifyRoundTrip(original, WorkerStagePreparation.class);
    }

    private static <T extends Message> void verifyRoundTrip(T original, Class<T> type) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var output = new ObjectOutputStream(bytes)) {
            output.writeObject(original);
        }
        byte[] encoded = bytes.toByteArray();
        assertFalse(new String(encoded, StandardCharsets.ISO_8859_1)
                .contains("com.google.protobuf.LazyStringArrayList"));
        try (var input = new ObjectInputStream(new ByteArrayInputStream(encoded))) {
            T restored = type.cast(input.readObject());
            assertEquals(original, restored);
            assertArrayEquals(original.toByteArray(), restored.toByteArray());
        }
    }
}
