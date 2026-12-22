package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;

import java.io.InvalidObjectException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PaimonExternalManifestIOTest {
    @Test
    void scopedManifestReaderRejectsSerializationInBothDirections() throws Exception {
        try (var io = new PaimonExternalManifestIO(List.of(), (uri, limit) -> {
            throw new AssertionError("Serialization cannot open a manifest");
        }); var stream = new ObjectOutputStream(OutputStream.nullOutputStream())) {
            assertThrows(NotSerializableException.class, () -> stream.writeObject(io));
            // Both Java serialization callbacks must reject rather than restore live authority.
            assertRejectsRead(io, PaimonExternalManifestIO.class.getDeclaredMethod(
                    "readObject", ObjectInputStream.class), (Object) null);
            assertRejectsRead(io, PaimonExternalManifestIO.class.getDeclaredMethod("readObjectNoData"));
        }
    }

    private static void assertRejectsRead(PaimonExternalManifestIO io, Method callback, Object... args) {
        callback.setAccessible(true);
        var failure = assertThrows(InvocationTargetException.class, () -> callback.invoke(io, args));
        assertInstanceOf(InvalidObjectException.class, failure.getCause());
    }
}
